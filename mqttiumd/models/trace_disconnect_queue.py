"""The trace family ``disconnect-queue`` of ``check_trace.py`` (MDisconnectQueue).

One plain connection's output, held while the shard's handle and the
coordinator submit, then written by the real socket task and read by the
client; recorded by fixture Q1's ``q1_records_*`` tests
(``crates/mqttiumd/src/net.rs``). Its design is in
``models/takeover/README.md``, section "Trace check". ``register`` is given
the checker's module and returns the family, its kept directory, its
fixtures and the filter of the tests that record them.
"""

from __future__ import annotations

NAME = "disconnect-queue"
# The frames as the records name them, and as the model does.
_FRAMES = {"DISCONNECT": "DISCONNECT", "PUBLISH:1": "PUBLISH1", "PUBLISH:2": "PUBLISH2"}
_MANDATORY = frozenset(
    {
        "AdmitCoordinator",
        "AdmitShard",
        "RejectSealed",
        "TakeBatch",
        "WriteOne",
        "DrainedPrefix",
    }
)
# ReaderEnds is not mandatory: in Q1 the queue is sealed and written out
# before the core closes, and the model's ReaderEnds then has nothing to
# change (the product's finish_task seals and drains an empty queue).
_ONCE = ("TaskRuns", "Close")


def register(ct):
    def check_obs(family, where: str, action: str, obs: dict) -> None:
        for key, value in obs.items():
            here = f"{where}: {action}.{key}"
            if key == "frame":
                if not isinstance(value, str) or value not in _FRAMES:
                    raise ct.Malformed(f"{here}: a frame beyond the scope: {value!r}")
            elif key == "queued":
                ct._count(here, value)
            elif key == "report":
                if value != "complete":
                    raise ct.Malformed(f"{here}: {value!r}")
            elif key in ("accepting", "end", "finished"):
                ct._bool(here, value)
            else:
                raise ct.Malformed(f"{here}: unknown observation")

    def check_trace(trace) -> None:
        rows = [row for rows in trace.actors.values() for row in rows]
        for label in _ONCE:
            count = sum(row["action"] == label for row in rows)
            if count != 1:
                raise ct.Malformed(f"{count} records {label}: the scope is one run of the task")

    def record(row: dict) -> str:
        obs = row["obs"]

        def flag(key: str) -> int:
            return int(obs[key]) if key in obs else -1

        fields = {
            "label": row["action"],
            "ord": row["ord"],
            "frame": _FRAMES[obs["frame"]] if "frame" in obs else "",
            "queued": obs.get("queued", -1),
            "accepting": flag("accepting"),
            "end": flag("end"),
            "finished": flag("finished"),
        }
        return "[" + ", ".join(f"{key} |-> {ct._tla(value)}" for key, value in fields.items()) + "]"

    def data(trace, coverage: bool) -> str:
        return ct._recs(trace, record) + ct._coverage(trace, coverage)

    def constants(_trace) -> str:
        return "    SealOnDisconnect = TRUE\n"

    family = ct.Family(
        directory=ct.MODELS / "takeover",
        model="MDisconnectQueue",
        trace_module="MDisconnectQueueTrace",
        scope={
            "shards": [1],
            "frames": {"coordinator": ["DISCONNECT"], "shard": ["PUBLISH:1", "PUBLISH:2"]},
            "transport": "plain",
            "replay": "q1-disconnect-queue",
            "from": "a connection's output held, nothing submitted",
            "to": "the task ended, the client read the end of the stream",
            "order": "one thread: emission order",
        },
        variants=({"planted": "none"}, {"planted": "no-seal"}),
        labels={
            "Admit": ct._label("coord", "frame queued"),
            "ShardAdmit": ct._label("shard", "frame queued", shard=True),
            "Refused": ct._label("coord", "frame queued"),
            "ShardRefused": ct._label("shard", "frame queued", shard=True),
            "TaskRuns": ct._label("task"),
            "ClientRead": ct._label("client", "frame"),
            "Close": ct._label("coord"),
            "WriteReported": ct._label("coord", "report frame"),
            "TaskEnded": ct._label("task", "accepting queued end finished"),
        },
        unsupported={
            "RefusedClosing": "a refusal for a closing connection is not in the model",
            "ShardRefusedClosing": "a refusal for a closing connection is not in the model",
            "RefusedFull": "a full queue is not in the scope",
            "ShardRefusedFull": "a full queue is not in the scope",
        },
        terminal="TaskEnded",
        terminal_actor="task",
        mandatory=lambda _scope: _MANDATORY,
        invariants=("TypeOK", "TerminalWire"),
        check_obs=check_obs,
        check_trace=check_trace,
        data=data,
        constants=constants,
    )
    replay = "q1-disconnect-queue"
    recorded = {
        "q1.ndjson": ct.Fixture(NAME, {"replay": replay, "planted": "none"}, "accepted"),
        "q1-no-seal.ndjson": ct.Fixture(
            NAME, {"replay": replay, "planted": "no-seal"}, "model-refused"
        ),
    }
    return family, family.directory / "trace", recorded, ("q1_records",)
