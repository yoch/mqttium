"""The trace family ``shard-detach``: MShardDetach, real threads.

Registered by ``check_trace.py``; its design is in
``models/shard-detach/README.md``, "Trace check". The run
(``runtime::tests::sharded_detach``) has the test thread as the
coordinator (``coord``), the subscriber's first connection on its reactor
thread (``io``) and the delivery shard on its own (``shard``); each
product thread records for itself and hands its buffer over. Records are
ordered across threads only by the causes they name, each a store and a
load, or a push and a take, of the product, and by the sections of the
connection's lock of its lanes towards the coordinator (``rd``) in which
the task pushed the DISCONNECT and the coordinator took it.
"""

from __future__ import annotations

import re
from types import ModuleType

COORD, IO, SHARD = "coord", "io", "shard1"
# <epoch>:<owner>:<sequence>, canonical integers.
_N = r"(?:0|[1-9][0-9]{0,19})"
_FRAME = re.compile(rf"{_N}:{_N}:{_N}")
_CONN = re.compile(rf"({_N}):({_N})")
_ACK = re.compile(r"ack:[0-9]{1,5}")
_WRITTEN = re.compile(rf"written:{_N}:{_N}:{_N}")
_QUEUED = re.compile(rf"queued:{_N}:{_N}:{_N}")

MANDATORY = frozenset(
    {
        "CoordMarkClosing",
        "IoPublishAck",
        "IoPublishWritten",
        "IoFinish",
        "CoordSendDetach",
        "ShardTryWrite",
        "ShardDrainIoAck",
        "ShardDrainIoWritten",
        "ShardStepTerminal",
        "ShardFinishCommit",
        "ShardFinishDetach",
        "CoordRemovePeer",
        "CoordAttachGen2",
        "DetachWhileAckPending",
        "DisconnectAfterAck",
    }
)
# The records whose cause is named only when the flag they loaded was set.
_OPTIONAL = {"SendDetach": "finished", "PeerRemoved": "detached", "IoFinish": "closing"}
# The records in one section of the lock of the lanes towards the
# coordinator: the DISCONNECT pushed by the task and taken by the
# coordinator.
_LANES = frozenset({"IoIncoming", "IncomingTaken"})
_PLANTED = ("none", "ignore-finish-inflight", "detach-before-finished", "removed-before-detached")
# The records that name the next generation; every other names the first.
_NEXT = frozenset({"AttachRequest", "Attached"})


_RECV = frozenset({"recv"})


def register(ct: ModuleType):
    Malformed = ct.Malformed

    def check_obs(family, where: str, action: str, obs: dict) -> None:
        scope = family.scope
        for key, value in obs.items():
            here = f"{where}: {action}.{key}"
            if key == "conn":
                found = _CONN.fullmatch(value) if isinstance(value, str) else None
                generation = 1 if action in _NEXT else 0
                if not found or (
                    found.group(1) != scope["session"]
                    or int(found.group(2)) != scope["generations"][generation]
                ):
                    raise Malformed(f"{here}: not the scope's connection {value!r}")
            elif key == "frame":
                if not isinstance(value, str) or not _FRAME.fullmatch(value):
                    raise Malformed(f"{here}: not a frame identity: {value!r}")
                parts = [int(part) for part in value.split(":")]
                if any(part > 2**64 - 1 for part in parts) or parts[1] != scope["owner"]:
                    raise Malformed(f"{here}: not a frame of the shard's owner: {value!r}")
            elif key == "packet_id":
                if type(value) is not int or value != scope["packet_id"]:
                    raise Malformed(f"{here}: not the scope's packet identifier: {value!r}")
            elif key in ("acks", "written", "queued", "indexed", "detaches", "terminal", "inflight"):
                ct._count(here, value)
            elif key in ("finished", "closing", "detached", "finishing", "retired"):
                ct._bool(here, value)
            elif key == "bound":
                ct._count(here, value)
            else:
                raise Malformed(f"{here}: unknown observation")

    def check_trace(trace) -> None:
        if set(trace.actors) != {COORD, IO, SHARD}:
            raise Malformed(f"actors {sorted(trace.actors)}, not coord, io and shard")
        frames = set()
        for actor, rows in trace.actors.items():
            for row in rows:
                obs = row["obs"]
                if "frame" in obs:
                    frames.add(obs["frame"])
                # A cause names what the record observed.
                if "packet_id" in obs:
                    cause = row.get("send", row.get("recv"))
                    if row["action"] != "FinishCommit" and cause != f"ack:{obs['packet_id']}":
                        raise Malformed(f"{actor}: {row['action']} names {cause!r}")
                if row["action"] in ("IoWritten", "WrittenTaken"):
                    cause = row.get("send", row.get("recv"))
                    if cause != f"written:{obs['frame']}":
                        raise Malformed(f"{actor}: {row['action']} names {cause!r}")
                if row["action"] in ("Write", "IoWritten"):
                    cause = row.get("send") if row["action"] == "Write" else row.get("recv")
                    if cause != f"queued:{obs['frame']}":
                        raise Malformed(f"{actor}: {row['action']} names {cause!r}")
                # A load names its cause exactly when it read the flag set.
                if row["action"] in _OPTIONAL and ("recv" in row) != obs[_OPTIONAL[row["action"]]]:
                    raise Malformed(f"{actor}: {row['action']} names a cause iff it read it")
                # Exactly one section of the lanes' lock where one is taken.
                locks = [section.split(":")[0] for section in row["sync"]]
                if locks != (["rd"] if row["action"] in _LANES else []):
                    raise Malformed(f"{actor}: {row['action']} in {row['sync']}, not its lock")
        # The DISCONNECT pushed once and taken once.
        for action in _LANES:
            count = sum(row["action"] == action for rows in trace.actors.values() for row in rows)
            if count != 1:
                raise Malformed(f"{count} records {action}, not one")
        # Push, then take, then closing: the coordinator took the
        # DISCONNECT in a later section of the lanes' lock than the one the
        # task pushed it in, and marked the connection closing after it.
        pushed = next(row for row in trace.actors[IO] if row["action"] == "IoIncoming")
        coord = [row["action"] for row in trace.actors[COORD]]
        taken = trace.actors[COORD][coord.index("IncomingTaken")]

        def section(row: dict) -> int:
            return int(row["sync"][0].split(":")[1])

        if section(taken) <= section(pushed):
            raise Malformed(
                f"the DISCONNECT taken in {taken['sync']}, not after its push in {pushed['sync']}"
            )
        if "MarkClosing" not in coord[coord.index("IncomingTaken") + 1 :]:
            raise Malformed("MarkClosing does not follow the DISCONNECT's take")
        # One frame: the delivery's PUBLISH, written once.
        if len(frames) != 1:
            raise Malformed(f"frames {sorted(frames)}: not the one delivery's frame")

    def record(row: dict, after: dict, scope: dict) -> str:
        obs = row["obs"]

        def flag(key: str) -> int:
            return int(obs[key]) if key in obs else -1

        bound = obs.get("bound", -1)
        if bound != -1:
            generations = scope["generations"]
            bound = generations.index(bound) + 1 if bound in generations else 0
        fields = {
            "label": row["action"],
            "after": set(after[(row["actor"], row["seq"] + 1)]),
            "finished": flag("finished"),
            "closing": flag("closing"),
            "detached": flag("detached"),
            "finishing": flag("finishing"),
            "acks": obs.get("acks", -1),
            "written": obs.get("written", -1),
            "queued": obs.get("queued", -1),
            "indexed": obs.get("indexed", -1),
            "bound": bound,
            "detaches": obs.get("detaches", -1),
            "terminal": obs.get("terminal", -1),
            "inflight": obs.get("inflight", -1),
            "retired": flag("retired"),
        }
        return "[" + ", ".join(f"{key} |-> {ct._tla(value)}" for key, value in fields.items()) + "]"

    def data(trace, coverage: bool) -> str:
        return ct._recs(trace, lambda row: record(row, trace.after, trace.scope)) + ct._coverage(
            trace, coverage
        )

    def constants(_trace) -> str:
        return '    Mutation = "None"\n    Unpublished = TRUE\n'

    label = ct._label
    family = ct.Family(
        directory=ct.MODELS / "shard-detach",
        model="MShardDetach",
        trace_module="MShardDetachTrace",
        scope={
            "shards": 1,
            "owner": 1,
            "client": "detach-sub",
            "session": "1",
            "generations": [1, 3],
            "packet_id": 1,
            "transport": "tcp",
            "preserve": True,
            "run": "detach-held-shard",
            "from": "the first connection attached to its shard, before the publication",
            "to": "the shard applied the attach of the client's next connection",
            "order": ct.REAL_THREADS,
        },
        variants=tuple({"planted": planted} for planted in _PLANTED),
        labels={
            "IncomingTaken": label(COORD, "conn", sync=frozenset({"rd"})),
            "MarkClosing": label(COORD, "conn", send="closing"),
            "SendDetach": label(
                COORD, "conn finished", recv="finished", send="detach", optional=_RECV
            ),
            "PeerRemoved": label(COORD, "conn detached", recv="detached", optional=_RECV),
            "AttachRequest": label(COORD, "conn detached", send="attach"),
            "IoAck": label(IO, "conn packet_id acks", send=_ACK),
            "IoIncoming": label(IO, "conn", sync=frozenset({"rd"})),
            "IoWritten": label(IO, "conn frame written", send=_WRITTEN, recv=_QUEUED),
            "IoFinish": label(
                IO, "conn closing", recv="closing", send="finished", optional=_RECV
            ),
            "Write": label(SHARD, "conn frame", send=_QUEUED),
            "WrittenTaken": label(SHARD, "conn frame queued indexed", recv=_WRITTEN),
            "Terminal": label(SHARD, "conn frame queued indexed"),
            "AckStep": label(SHARD, "conn packet_id acks finishing", recv=_ACK),
            "FinishCommit": label(SHARD, "conn packet_id finishing"),
            "DetachTaken": label(SHARD, "conn acks queued indexed", recv="detach"),
            "Detached": label(
                SHARD, "conn acks written queued indexed finishing retired", send="detached"
            ),
            "Attached": label(SHARD, "conn bound detaches terminal inflight", recv="attach"),
        },
        unsupported={},
        terminal="Attached",
        terminal_actor=SHARD,
        mandatory=lambda _scope: MANDATORY,
        invariants=(
            "TypeOK",
            "NoWriteAfterClosing",
            "TerminalIndexExact",
            "NoDetachWithPendingWork",
            "NoOverlapWithNextGen",
            "NoRemovalBeforeDetach",
            "TerminalConsistent",
        ),
        check_obs=check_obs,
        check_trace=check_trace,
        data=data,
        constants=constants,
    )
    run = "detach-held-shard"
    recorded = {
        "detach.ndjson": ct.Fixture(
            "shard-detach", {"run": run, "planted": "none"}, "accepted", stable=False
        ),
        **{
            name: ct.Fixture(
                "shard-detach", {"run": run, "planted": planted}, "model-refused", stable=False
            )
            for name, planted in (
                ("detach-ignore-finish-inflight.ndjson", "ignore-finish-inflight"),
                ("detach-before-finished.ndjson", "detach-before-finished"),
                ("detach-removed-before-detached.ndjson", "removed-before-detached"),
            )
        },
    }
    return family, family.directory / "trace", recorded, ("sharded_detach",)
