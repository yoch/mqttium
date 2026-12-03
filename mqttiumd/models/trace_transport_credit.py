"""The trace family ``transport-credit``: MTransportCredit, real threads.

Registered by ``check_trace.py``; its design is in
``models/transport-credit/README.md``, "Trace check". The run
(``net::tests::credit_trace``) has the test thread as the core and the
connection's task on its reactor thread, which records for itself and
hands its buffer over at ``retire``. Records are ordered across threads
only by the sections of the output lock (``ol``) and of the lock of the
lanes towards the core (``rl``), and by ``finished``, stored by ``retire``
and read by the core.
"""

from __future__ import annotations

import re
from types import ModuleType

CORE, TASK = "core", "task"
_CORE_LABELS = frozenset({"Submit", "Collect", "FinishClose"})
_KINDS = ("Started", "NotStarted", "Complete", "Failed")
# <epoch>:<owner>:<sequence>@<session>:<generation>, canonical integers.
_N = r"(?:0|[1-9][0-9]{0,19})"
_FRAME = re.compile(rf"{_N}:{_N}:{_N}@{_N}:{_N}")
# What ends the task: the model action the code of `Task::finish` stands for.
_END = {
    "cancelled": "TaskCancelled",
    "write_timeout": "TaskDeadline",
    "write_result_queue_full": "TaskDeadline",
    "output_expiry_offset": "TaskSealFails",
}

MANDATORY = frozenset(
    {
        "CoreSubmit",
        "TaskTake",
        "CoalescedTake",
        "TaskStart",
        "TaskDeadline",
        "FinishRetire",
        "RetiredPrefix",
        "FinishSeal",
        "FinishPublish",
        "FinishFlag",
        "CoreCollect",
        "CoreFinishClose",
    }
)


def register(ct: ModuleType):
    Malformed = ct.Malformed

    def frame(family, where: str, value) -> str:
        if not isinstance(value, str) or not _FRAME.fullmatch(value):
            raise Malformed(f"{where}: not a frame identity: {value!r}")
        if any(int(part) > 2**64 - 1 for part in re.split("[:@]", value)):
            raise Malformed(f"{where}: not a frame identity: {value!r}")
        if value not in family.scope["frames"]:
            raise Malformed(f"{where}: frame {value} is not one of the scope's connection")
        return value

    def receipt(family, where: str, value) -> None:
        if not isinstance(value, list) or len(value) != 2 or value[1] not in _KINDS:
            raise Malformed(f"{where}: not a receipt: {value!r}")
        frame(family, where, value[0])

    def check_obs(family, where: str, action: str, obs: dict) -> None:
        for key, value in obs.items():
            here = f"{where}: {action}.{key}"
            if key == "frame":
                frame(family, here, value)
            elif key == "frames":
                if not isinstance(value, list):
                    raise Malformed(f"{here}: {value!r}")
                for item in value:
                    frame(family, here, item)
                if len(set(value)) != len(value):
                    raise Malformed(f"{here}: a frame named twice: {value!r}")
            elif key in ("queued", "held"):
                ct._count(here, value)
            elif key in ("timed", "progress", "finished"):
                ct._bool(here, value)
            elif key == "receipt":
                receipt(family, here, value)
            elif key == "published":
                if not isinstance(value, list):
                    raise Malformed(f"{here}: {value!r}")
                for item in value:
                    receipt(family, here, item)
            elif key == "code":
                if not isinstance(value, str) or not re.fullmatch(r"[a-z_]+", value):
                    raise Malformed(f"{here}: {value!r}")
            else:
                raise Malformed(f"{here}: unknown observation")
        if action in ("Take", "Start", "Complete", "NotStarted") and not obs["frames"]:
            raise Malformed(f"{where}: {action} of no frame")

    def check_trace(trace) -> None:
        if set(trace.actors) != {CORE, TASK}:
            raise Malformed(f"actors {sorted(trace.actors)}, not core and task")
        for actor, rows in trace.actors.items():
            for row in rows:
                if (row["action"] in _CORE_LABELS) != (actor == CORE):
                    raise Malformed(f"{actor}: {row['action']} is not a step of this actor")
        # Each frame is submitted once, in the scope's order: numbering it
        # by the scope then erases nothing.
        submitted = [row["obs"]["frame"] for row in trace.actors[CORE] if row["action"] == "Submit"]
        if submitted != trace.scope["frames"][: len(submitted)]:
            raise Malformed(f"frames submitted as {submitted}, not in the scope's order")

    def record(row: dict, after: dict, frames: list[str]) -> str:
        obs = row["obs"]

        def number(identity: str) -> int:
            return frames.index(identity) + 1

        def flag(key: str) -> int:
            return int(obs[key]) if key in obs else -1

        def receipts(items) -> tuple:
            return tuple((number(item[0]), item[1]) for item in items)

        fields = {
            "label": row["action"],
            "after": set(after[(row["actor"], row["seq"] + 1)]),
            "held": {section.split(":")[0] for section in row["sync"]},
            "frame": number(obs["frame"]) if "frame" in obs else 0,
            "frames": tuple(number(item) for item in obs.get("frames", [])),
            "queued": obs.get("queued", -1),
            "timed": flag("timed"),
            "published": receipts(obs.get("published", [])),
            "progress": flag("progress"),
            "heldN": obs.get("held", -1),
            "end": _END.get(obs.get("code", ""), "TaskTransportError"),
            "receipt": receipts([obs["receipt"]])[0] if "receipt" in obs else (0, ""),
            "finished": flag("finished"),
        }
        return "[" + ", ".join(f"{key} |-> {ct._tla(value)}" for key, value in fields.items()) + "]"

    def data(trace, coverage: bool) -> str:
        frames = trace.scope["frames"]
        return ct._recs(trace, lambda row: record(row, trace.after, frames)) + ct._coverage(
            trace, coverage
        )

    def constants(trace) -> str:
        scope = trace.scope
        return (
            f"    NumFrames = {len(scope['frames'])}\n"
            f"    OutSlots = {scope['out_slots']}\n"
            f"    WrittenCap = {scope['written_cap']}\n"
            f"    Burst = {scope['burst']}\n"
            f"    Coalesce = {scope['coalesce']}\n"
            f"    Writable = {ct._tla(scope['writable'])}\n"
            f"    Preserve = {ct._tla(scope['preserve'])}\n"
            '    Mutation = "none"\n'
        )

    out = frozenset({"ol"})
    lanes = frozenset({"rl"})
    label = ct._label
    family = ct.Family(
        directory=ct.MODELS / "transport-credit",
        model="MTransportCredit",
        trace_module="MTransportCreditTrace",
        scope={
            "frames": ["1:1:1@1:1", "1:1:2@1:1"],
            "out_slots": 256,
            "written_cap": 522,
            "burst": 64,
            "coalesce": 32,
            "writable": "any",
            "preserve": True,
            "transport": "tcp",
            "from": "a fresh plain connection, its output held, before the core's first frame",
            "to": "the core read the task's end and every receipt",
            "order": ct.REAL_THREADS,
        },
        variants=tuple(
            {"run": "credit-partial-write-timeout", "planted": planted}
            for planted in ("none", "finished-first")
        ),
        labels={
            "Submit": label(CORE, "frame queued", sync=out),
            "Collect": label(CORE, "receipt", sync=lanes),
            "FinishClose": label(CORE, "finished", recv="finished"),
            "Take": label(TASK, "frames queued", sync=out),
            "Start": label(TASK, "frames timed"),
            "Complete": label(TASK, "frames"),
            "NotStarted": label(TASK, "frames"),
            "Flush": label(TASK, "published progress held", sync=lanes),
            "End": label(TASK, "code"),
            "Retire": label(TASK, "frames"),
            "Seal": label(TASK, "frames", sync=out),
            "Publish": label(TASK, "published progress", sync=lanes),
            "Flag": label(TASK, send="finished"),
        },
        unsupported={},
        terminal="FinishClose",
        terminal_actor=CORE,
        mandatory=lambda _scope: MANDATORY,
        invariants=(
            "TypeOK",
            "LanesFit",
            "ReportsBounded",
            "AtMostOneTerminal",
            "StartedBeforeTerminal",
            "NothingAfterFinished",
            "TerminalWhenRoom",
            "OneResultPerFrame",
            "RetiredFramesResolved",
            "FactsPreserved",
        ),
        check_obs=check_obs,
        check_trace=check_trace,
        data=data,
        constants=constants,
    )
    run = "credit-partial-write-timeout"
    recorded = {
        "credit.ndjson": ct.Fixture(
            "transport-credit", {"run": run, "planted": "none"}, "accepted", stable=False
        ),
        "credit-finished-first.ndjson": ct.Fixture(
            "transport-credit",
            {"run": run, "planted": "finished-first"},
            "model-refused",
            stable=False,
        ),
    }
    return family, family.directory / "trace", recorded, ("credit_records",)
