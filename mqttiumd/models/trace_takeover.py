"""The trace family ``takeover``: MTakeoverInFlight, real threads.

Registered by ``check_trace.py``; its design is in
``models/takeover/README.md``, "Trace check". The run
(``runtime::tests::takeover_trace``) has the test thread as the core (the
single owner's runtime) and the tasks of the old and the new connection on
their reactor threads, each of which records for itself and hands its
buffer over at ``retire``. Records are ordered across threads only by the
sections of each connection's output lock (``ol``, ``on``) and lanes' lock
(``rl``, ``rn``), by ``cancel:<role>``, stored by the core and read by the
task, and by ``finished:<role>``, stored by ``retire`` and read by the
core.
"""

from __future__ import annotations

import re
from types import ModuleType

CORE = "core"
ROLES = ("old", "new")
_TASK = re.compile("old|new")
_TASK_LABELS = frozenset({"End", "Seal", "Publish", "Flag"})
_KINDS = ("Complete", "Failed")
# <epoch>:<owner>:<sequence>@<session>:<generation>, canonical integers.
_N = r"(?:0|[1-9][0-9]{0,19})"
_FRAME = re.compile(rf"({_N}):({_N}):({_N})@({_N}):({_N})")
_CANCEL = re.compile("cancel:(?:old|new)")
_FINISHED = re.compile("finished:(?:old|new)")
_BOUND = {"none": 0, "old": 1, "new": 2}
# The locks of each role: output, lanes towards the core.
_LOCKS = {"old": ("ol", "rl"), "new": ("on", "rn")}

MANDATORY = frozenset(
    {
        "CoreSubmit",
        "NewConnect",
        "CoreCloseDue",
        "CoreCloseOther",
        "CoreStopCancel",
        "CoreStopShut",
        "CoreStopRecord",
        "CoreCollect",
        "CoreFinishClose",
        "CoreOpenNew",
        "OwnerFrameResult",
        "OwnerClosed",
        "OwnerOpen",
        "TaskCancelled",
        "TaskSeal",
        "TaskFinish",
    }
)


def register(ct: ModuleType):
    Malformed = ct.Malformed

    def frame(family, where: str, value, conn: str) -> str:
        found = _FRAME.fullmatch(value) if isinstance(value, str) else None
        if not found or any(int(part) > 2**64 - 1 for part in found.groups()):
            raise Malformed(f"{where}: not a frame identity: {value!r}")
        scope = family.scope
        generation = scope["generations"][ROLES.index(conn)]
        if (
            int(found.group(2)) != scope["owner"]
            or found.group(4) != scope["session"]
            or int(found.group(5)) != generation
        ):
            raise Malformed(f"{where}: {value} is not a frame of the {conn} connection")
        return value

    def check_obs(family, where: str, action: str, obs: dict) -> None:
        conn = obs.get("conn")
        if "conn" in obs and conn not in ROLES:
            raise Malformed(f"{where}: {action}.conn {conn!r}")
        for key, value in obs.items():
            here = f"{where}: {action}.{key}"
            if key == "conn":
                continue
            if key == "frame":
                frame(family, here, value, conn)
            elif key == "frames":
                if not isinstance(value, list):
                    raise Malformed(f"{here}: {value!r}")
                for item in value:
                    frame(family, here, item, conn)
                if len(set(value)) != len(value):
                    raise Malformed(f"{here}: a frame named twice: {value!r}")
            elif key in ("receipt", "receipts", "published"):
                items = [value] if key == "receipt" else value
                if not isinstance(items, list):
                    raise Malformed(f"{here}: {value!r}")
                for item in items:
                    if not isinstance(item, list) or len(item) != 2 or item[1] not in _KINDS:
                        raise Malformed(f"{here}: not a receipt: {item!r}")
                    frame(family, here, item[0], conn)
            elif key == "kind":
                if value not in _KINDS:
                    raise Malformed(f"{here}: {value!r}")
            elif key == "bound":
                if value not in _BOUND:
                    raise Malformed(f"{here}: {value!r}")
            elif key in ("queued", "failed", "peers", "inputs"):
                ct._count(here, value)
            elif key in ("shut", "present", "old_present", "finished"):
                ct._bool(here, value)
            elif key == "code":
                if not isinstance(value, str) or not re.fullmatch(r"[a-z_]+", value):
                    raise Malformed(f"{here}: {value!r}")
            else:
                raise Malformed(f"{here}: unknown observation")

    def check_trace(trace) -> None:
        if set(trace.actors) != {CORE, *ROLES}:
            raise Malformed(f"actors {sorted(trace.actors)}, not core, old and new")
        for actor, rows in trace.actors.items():
            for row in rows:
                action, obs = row["action"], row["obs"]
                if (action in _TASK_LABELS) == (actor == CORE):
                    raise Malformed(f"{actor}: {action} is not a step of this actor")
                if actor != CORE and obs["conn"] != actor:
                    raise Malformed(f"{actor}: {action} of the {obs['conn']} connection")
                for side in ("send", "recv"):
                    if side in row and row[side].split(":")[1] != obs["conn"]:
                        raise Malformed(f"{actor}: {action} names {row[side]!r}")
                output, lanes = _LOCKS.get(obs.get("conn"), ("", ""))
                for section in row["sync"]:
                    lock = section.split(":")[0]
                    if lock not in (output, lanes):
                        raise Malformed(f"{actor}: {action} in {section}, not a lock of its connection")
        # The frames are numbered in their order of submission, the old
        # connection's first: each submitted once, as many as the scope's.
        scope = trace.scope
        submitted = [
            (row["obs"]["conn"], row["obs"]["frame"])
            for row in trace.actors[CORE]
            if row["action"] == "Submit"
        ]
        expected = ["old"] * scope["num_old"] + ["new"] * scope["num_new"]
        if [conn for conn, _ in submitted] != expected:
            raise Malformed(f"frames submitted by {[c for c, _ in submitted]}, not {expected}")
        frames = [name for _, name in submitted]
        if len(set(frames)) != len(frames):
            raise Malformed(f"a frame submitted twice: {frames}")
        for actor, rows in trace.actors.items():
            for row in rows:
                obs = row["obs"]
                named = [obs["frame"]] if "frame" in obs else list(obs.get("frames", []))
                named += [item[0] for item in ([obs["receipt"]] if "receipt" in obs else [])]
                named += [item[0] for item in obs.get("published", [])]
                named += [item[0] for item in obs.get("receipts", [])]
                for name in named:
                    if name not in frames:
                        raise Malformed(f"{actor}: {row['action']} names {name}, never submitted")
        # The core applies a receipt it took from the lane: each Collect
        # names the next receipt of its connection's Drains, in order; a
        # receipt taken and not applied is skipped (a plain close drops
        # what follows a Failed).
        drained: dict[str, list] = {role: [] for role in ROLES}
        for row in trace.actors[CORE]:
            obs = row["obs"]
            if row["action"] == "Drain":
                drained[obs["conn"]].extend(obs["receipts"])
            elif row["action"] == "Collect":
                left = drained[obs["conn"]]
                if obs["receipt"] not in left:
                    raise Malformed(f"core: Collect of {obs['receipt']}, not a receipt taken")
                del left[: left.index(obs["receipt"]) + 1]
        # Each task's end is read by the core: one `Finished` per role.
        finished = [row["obs"]["conn"] for row in trace.actors[CORE] if row["action"] == "Finished"]
        if sorted(finished) != sorted(ROLES):
            raise Malformed(f"the core read the end of {finished}, not of both tasks")
        trace.scope = {**scope, "_frames": frames}

    def record(row: dict, after: dict, frames: list[str]) -> str:
        obs = row["obs"]

        def number(identity: str) -> int:
            return frames.index(identity) + 1

        def flag(key: str) -> int:
            return int(obs[key]) if key in obs else -1

        conn = obs.get("conn")
        fields = {
            "label": row["action"],
            "after": set(after[(row["actor"], row["seq"] + 1)]),
            "g": ROLES.index(conn) + 1 if conn in ROLES else 0,
            "frame": number(obs["frame"]) if "frame" in obs else 0,
            "frames": tuple(number(item) for item in obs.get("frames", [])),
            "queued": obs.get("queued", -1),
            "receipt": (number(obs["receipt"][0]), obs["receipt"][1]) if "receipt" in obs else (0, ""),
            "published": tuple((number(item[0]), item[1]) for item in obs.get("published", [])),
            "receipts": tuple((number(item[0]), item[1]) for item in obs.get("receipts", [])),
            "shut": flag("shut"),
            "present": flag("present"),
            "failed": obs.get("failed", -1),
            "oldPresent": flag("old_present"),
            "kind": obs.get("kind", ""),
            "bound": _BOUND.get(obs.get("bound", ""), -1),
            "code": obs.get("code", ""),
            "finished": flag("finished"),
            "peers": obs.get("peers", -1),
            "inputs": obs.get("inputs", -1),
        }
        return "[" + ", ".join(f"{key} |-> {ct._tla(value)}" for key, value in fields.items()) + "]"

    def data(trace, coverage: bool) -> str:
        frames = trace.scope["_frames"]
        return ct._recs(trace, lambda row: record(row, trace.after, frames)) + ct._coverage(
            trace, coverage
        )

    def constants(trace) -> str:
        scope = trace.scope
        return (
            f"    NumOld = {scope['num_old']}\n"
            f"    NumNew = {scope['num_new']}\n"
            f"    OutSlots = {scope['out_slots']}\n"
            f"    WrittenCap = {scope['written_cap']}\n"
            f"    Preserve = {ct._tla(scope['preserve'])}\n"
            f"    Deferred = {ct._tla(scope['deferred'])}\n"
            '    Mutation = "none"\n'
        )

    output = frozenset({"ol", "on"})
    lanes = frozenset({"rl", "rn"})
    label = ct._label
    family = ct.Family(
        directory=ct.MODELS / "takeover",
        model="MTakeoverInFlight",
        trace_module="MTakeoverInFlightTrace",
        scope={
            "client": "take-sub",
            "session": "1",
            "owner": 0,
            "generations": [1, 3],
            "num_old": 1,
            "num_new": 2,
            "out_slots": 256,
            "written_cap": 522,
            "preserve": True,
            "deferred": False,
            "version": "3.1.1",
            "transport": "tcp",
            "run": "takeover-held-output",
            "from": "the old connection subscribed, its output held, before the publication",
            "to": "the core read both tasks' end and the settled state",
            "order": ct.REAL_THREADS,
        },
        variants=tuple({"planted": planted} for planted in ("none", "record-before-shutdown")),
        labels={
            "Submit": label(CORE, "conn frame queued", sync=output),
            "NewConnect": label(CORE, "conn"),
            "BeginClose": label(CORE, "conn"),
            "StopCancel": label(CORE, "conn", send=_CANCEL),
            "StopShut": label(CORE, "conn shut"),
            "StopRecord": label(CORE, "conn"),
            "Drain": label(CORE, "conn receipts", sync=lanes),
            "Collect": label(CORE, "conn receipt"),
            "FinishClose": label(CORE, "conn present failed"),
            "OpenNew": label(CORE, "conn old_present"),
            "OwnerFrame": label(CORE, "conn frame kind bound"),
            "OwnerClosed": label(CORE, "conn bound"),
            "OwnerOpen": label(CORE, "bound"),
            "Finished": label(CORE, "conn finished", recv=_FINISHED),
            "Settled": label(CORE, "peers inputs bound"),
            "End": label(_TASK, "conn code", recv=_CANCEL),
            "Seal": label(_TASK, "conn frames", sync=output),
            "Publish": label(_TASK, "conn published", sync=lanes),
            "Flag": label(_TASK, "conn", send=_FINISHED),
        },
        unsupported={},
        terminal="Settled",
        terminal_actor=CORE,
        mandatory=lambda _scope: MANDATORY,
        invariants=(
            "TypeOK",
            "LanesFit",
            "OneResultPerFrame",
            "RetiredFramesResolved",
            "NoForeignEnd",
            "OldClosedBeforeNewBound",
            "OldSilentOnceNewBound",
            "ClosedIsShut",
            "RecordedIsShut",
            "NoWriteAfterRecord",
        ),
        check_obs=check_obs,
        check_trace=check_trace,
        data=data,
        constants=constants,
    )
    run = "takeover-held-output"
    recorded = {
        "takeover.ndjson": ct.Fixture(
            "takeover", {"run": run, "planted": "none"}, "accepted", stable=False
        ),
        "takeover-record-before-shutdown.ndjson": ct.Fixture(
            "takeover",
            {"run": run, "planted": "record-before-shutdown"},
            "model-refused",
            stable=False,
        ),
    }
    return family, family.directory / "trace", recorded, ("takeover_trace",)
