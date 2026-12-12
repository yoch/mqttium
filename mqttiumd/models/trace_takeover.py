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
core's retiring pass. Two runs: every frame held in its queue
(``takeover-held-output``), and the old task writing a frame when the
takeover closes it (``takeover-write-in-progress``).
"""

from __future__ import annotations

import re
from types import ModuleType

CORE = "core"
ROLES = ("old", "new")
_TASK = re.compile("old|new")
_TASK_LABELS = frozenset({"End", "Take", "Check", "Write", "Report", "Seal", "Publish", "Flag"})
# The lock a protected record runs in, one section of it: 0 the output, 1
# the lanes towards the core.
_LOCK_OF = {
    "Submit": 0,
    "Take": 0,
    "Seal": 0,
    "Drain": 1,
    "StopRecord": 1,
    "End": 1,
    "Report": 1,
    "Publish": 1,
}
_KINDS = ("Complete", "Failed")
# <epoch>:<owner>:<sequence>@<session>:<generation>, canonical integers.
_N = r"(?:0|[1-9][0-9]{0,19})"
_FRAME = re.compile(rf"({_N}):({_N}):({_N})@({_N}):({_N})")
_CANCEL = re.compile("cancel:(?:old|new)")
_FINISHED = re.compile("finished:(?:old|new)")
_BOUND = {"none": 0, "old": 1, "new": 2}
# The reason each connection of every run is closed for, in the core's
# order: the old by the takeover, then the new by its client's DISCONNECT.
_CLOSES = {"old": "session_taken_over", "new": "client_disconnect"}
# The locks of each role: output, lanes towards the core.
_LOCKS = {"old": ("ol", "rl"), "new": ("on", "rn")}

# The core's load of a task's `finished` (CoreSeeFinished) is not among
# them: a close whose lane already held every receipt of its connection
# has no frame left and finishes without it (ADR 0076; CoreFinishClose
# with Preserve), which a run on real threads may or may not reach. When
# the core loads it, its record is checked as any other.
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
        "TaskFlag",
    }
)
# The run whose old task writes: its writes witnessed too.
WRITE_RUN = "takeover-write-in-progress"
WRITES = frozenset({"TaskTake", "TaskCheck", "TaskWrite", "TaskReport", "CancelledMidWrite"})
_RUNS = {
    "takeover-held-output": {
        "num_old": 1,
        "num_new": 2,
        "from": "the old connection subscribed, its output held, before the publication",
    },
    WRITE_RUN: {
        "num_old": 2,
        "num_new": 3,
        "from": "the old connection subscribed on minimal socket buffers, its client reading "
        "nothing, before the publications",
    },
}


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
            elif key in ("frames", "failed"):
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
            elif key in ("queued", "peers", "inputs"):
                ct._count(here, value)
            elif key in ("shut", "old_present", "finished", "inserted", "seen"):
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
                # A protected step in exactly one section of its lock.
                locks = [section.split(":")[0] for section in row["sync"]]
                if action in _LOCK_OF and locks != [(output, lanes)[_LOCK_OF[action]]]:
                    raise Malformed(f"{actor}: {action} in {row['sync']}, not one section of its lock")
                # A task names the core's cancellation exactly when it ended
                # on reading it.
                if action == "End" and ("recv" in row) != (obs["code"] == "cancelled"):
                    raise Malformed(f"{actor}: End {obs['code']} names {row.get('recv')!r}")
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
                named += list(obs.get("failed", []))
                named += [item[0] for item in ([obs["receipt"]] if "receipt" in obs else [])]
                named += [item[0] for item in obs.get("published", [])]
                named += [item[0] for item in obs.get("receipts", [])]
                for name in named:
                    if name not in frames:
                        raise Malformed(f"{actor}: {row['action']} names {name}, never submitted")
        # The core applies the receipts it took from the lane in order: each
        # Collect the next receipt of its connection's last Drain, a Failed
        # as any other (ADR 0076: a close reads the lane to its end before
        # it fails a frame); a Drain only once the one before was applied
        # whole.
        taken: dict[str, list] = {role: [] for role in ROLES}
        for row in trace.actors[CORE]:
            obs = row["obs"]
            if row["action"] == "Drain":
                if taken[obs["conn"]]:
                    raise Malformed(f"core: Drain of {obs['conn']} before its last take was applied")
                taken[obs["conn"]] = list(obs["receipts"])
            elif row["action"] == "Collect":
                left = taken[obs["conn"]]
                if not left or left[0] != obs["receipt"]:
                    raise Malformed(f"core: Collect of {obs['receipt']}, not the next receipt taken")
                left.pop(0)
        # Each connection closed once, for the reason its run sets: the old
        # by the takeover, the new by its client's DISCONNECT.
        closes = [
            (row["obs"]["conn"], row["obs"]["code"])
            for row in trace.actors[CORE]
            if row["action"] == "BeginClose"
        ]
        if closes != list(_CLOSES.items()):
            expected = list(_CLOSES.items())
            raise Malformed(f"closes {closes}, not the expected close reasons {expected}")
        # The core's load of a task's end is recorded once at most.
        finished = [row["obs"]["conn"] for row in trace.actors[CORE] if row["action"] == "Finished"]
        if len(set(finished)) != len(finished):
            raise Malformed(f"the core read the end of {finished}: one load each")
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
            "inserted": flag("inserted"),
            "seen": flag("seen"),
            "failed": tuple(number(item) for item in obs.get("failed", [])),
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
            "out_slots": 256,
            "written_cap": 522,
            "preserve": True,
            "deferred": False,
            "version": "3.1.1",
            "transport": "tcp",
            "to": "the core read both tasks' end and the settled state",
            "order": ct.REAL_THREADS,
        },
        variants=(
            {"run": "takeover-held-output", **_RUNS["takeover-held-output"], "planted": "none"},
            {
                "run": "takeover-held-output",
                **_RUNS["takeover-held-output"],
                "planted": "record-before-shutdown",
            },
            {"run": WRITE_RUN, **_RUNS[WRITE_RUN], "planted": "none"},
        ),
        labels={
            "Submit": label(CORE, "conn frame queued", sync=output),
            "NewConnect": label(CORE, "conn"),
            "BeginClose": label(CORE, "conn code"),
            "StopCancel": label(CORE, "conn", send=_CANCEL),
            "StopShut": label(CORE, "conn shut"),
            "StopRecord": label(CORE, "conn inserted", sync=lanes),
            "Drain": label(CORE, "conn receipts", sync=lanes),
            "Collect": label(CORE, "conn receipt"),
            "FinishClose": label(CORE, "conn failed seen"),
            "OpenNew": label(CORE, "conn old_present"),
            "OwnerFrame": label(CORE, "conn frame kind bound"),
            "OwnerClosed": label(CORE, "conn bound"),
            "OwnerOpen": label(CORE, "bound"),
            "Finished": label(CORE, "conn finished", recv=_FINISHED),
            "Settled": label(CORE, "peers inputs bound"),
            "End": label(
                _TASK, "conn code inserted", recv=_CANCEL, sync=lanes, optional=frozenset({"recv"})
            ),
            "Take": label(_TASK, "conn frames", sync=output),
            "Check": label(_TASK, "conn frame"),
            "Write": label(_TASK, "conn frame"),
            "Report": label(_TASK, "conn published", sync=lanes),
            "Seal": label(_TASK, "conn frames", sync=output),
            "Publish": label(_TASK, "conn published", sync=lanes),
            "Flag": label(_TASK, "conn", send=_FINISHED),
        },
        unsupported={},
        terminal="Settled",
        terminal_actor=CORE,
        mandatory=lambda scope: MANDATORY | (WRITES if scope["run"] == WRITE_RUN else frozenset()),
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
        "takeover-write-in-progress.ndjson": ct.Fixture(
            "takeover", {"run": WRITE_RUN, "planted": "none"}, "accepted", stable=False
        ),
    }
    return family, family.directory / "trace", recorded, ("takeover_trace",)
