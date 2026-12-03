"""The trace family ``inline-lease``: MInlineLease, real threads.

Registered by ``check_trace.py``; its design is in
``models/inline-lease/README.md``, "Trace check". The run
(``runtime_tests::sharded_lease::lease_trace``) has the test thread as the
coordinator and the subscriber's delivery shard on its own thread, which
records for the run its pool names and hands its buffer over at its exit.
Records are ordered across threads only by the coordinator's lane to the
shard (``lane<owner>:<n>``) and by the publication of an acknowledged
sequence an admission read.
"""

from __future__ import annotations

import re
from types import ModuleType

COORD, SHARD = "coord", "dshard"
_COORD_LABELS = frozenset({"Start", "Admit", "Reply", "Send", "End"})
_MESSAGES = frozenset(
    {
        "Attach",
        "Detach",
        "Retire",
        "NotifyDirty",
        "DirtyBarrier",
        "InlineCommitted",
        "Qos0Deliver",
        "MessagesExpired",
        "Test",
    }
)
# <incarnation>:<owner>:<epoch>:<sequence>, canonical integers.
_N = r"(?:0|[1-9][0-9]{0,19})"
_OPERATION = re.compile(rf"{_N}:{_N}:{_N}:{_N}")
_MAX = 2**64 - 1
IDS = 4

MANDATORY = frozenset(
    {
        "Start",
        "Admit",
        "Reply",
        "CoordSend",
        "Recv",
        "ApplyInline",
        "Emit",
        "Ack",
        "AckReleased",
        "End",
    }
)


def register(ct: ModuleType):
    Malformed = ct.Malformed

    def operation(where: str, value) -> str:
        if not isinstance(value, str) or not _OPERATION.fullmatch(value):
            raise Malformed(f"{where}: not an operation identity: {value!r}")
        parts = [int(part) for part in value.split(":")]
        if any(part > _MAX for part in parts) or parts[3] == 0:
            raise Malformed(f"{where}: not an operation identity: {value!r}")
        return value

    def packet_id(where: str, value) -> int:
        if type(value) is not int or not 1 <= value <= 65535:
            raise Malformed(f"{where}: not a packet identifier: {value!r}")
        return value

    def identifiers(where: str, value) -> None:
        if not isinstance(value, list):
            raise Malformed(f"{where}: {value!r}")
        for item in value:
            packet_id(where, item)
        if value != sorted(set(value)):
            raise Malformed(f"{where}: identifiers not distinct and ascending: {value!r}")

    def claims(where: str, value) -> None:
        if not isinstance(value, list):
            raise Malformed(f"{where}: {value!r}")
        for item in value:
            if not isinstance(item, list) or len(item) != 2:
                raise Malformed(f"{where}: not a claim: {item!r}")
            operation(where, item[0])
            packet_id(where, item[1])

    def check_obs(family, where: str, action: str, obs: dict) -> None:
        for key, value in obs.items():
            here = f"{where}: {action}.{key}"
            if key == "pid":
                packet_id(here, value)
            elif key in ("dirty", "acked", "inflight"):
                ct._count(here, value)
                if value > _MAX:
                    raise Malformed(f"{here}: {value!r}")
            elif key in ("eligible", "mine", "released"):
                ct._bool(here, value)
            elif key == "used":
                identifiers(here, value)
            elif key == "received":
                if not isinstance(value, list) or any(
                    type(item) is not int or not 1 <= item <= 255 for item in value
                ):
                    raise Malformed(f"{here}: {value!r}")
            elif key in ("op", "claim"):
                operation(here, value)
            elif key == "batch":
                if value != "none":
                    operation(here, value)
            elif key == "outcome":
                if value not in ("committed", "rejected", "unknown", "other"):
                    raise Malformed(f"{here}: {value!r}")
                if value != "committed":
                    raise Malformed(
                        f"{here}: a reply {value}: only committed admissions are in scope"
                    )
            elif key == "claims":
                claims(here, value)
            elif key == "msg":
                if value not in _MESSAGES:
                    raise Malformed(f"{here}: {value!r}")
            else:
                raise Malformed(f"{here}: unknown observation")
        if action in ("Send", "Recv"):
            if obs["mine"] and obs["msg"] != "InlineCommitted":
                raise Malformed(
                    f"{where}: {action} of {obs['msg']} for the session: outside the scope"
                )
            if obs["mine"] != bool(obs["claims"]) or len(obs["claims"]) > 1:
                raise Malformed(f"{where}: {action} claims {obs['claims']!r}, mine {obs['mine']}")
        if action == "Reply" and (len(obs["claims"]) != 1 or obs["batch"] != obs["op"]):
            raise Malformed(
                f"{where}: Reply of {obs['op']} with batch {obs['batch']} and claims "
                f"{obs['claims']!r}: not one inline claim of its admission"
            )

    def numbering(trace) -> dict:
        """The publication of each record, numbered by the order of the
        admissions, and the lease sequences renumbered from the start."""
        coord = trace.actors[COORD]
        start = coord[0]["obs"]
        offset = start["dirty"] - 1
        admits = [row for row in coord if row["action"] == "Admit"]
        by_pid = {}
        for p, row in enumerate(admits, 1):
            pid = row["obs"]["pid"]
            if pid in by_pid:
                raise Malformed(f"identifier {pid} claimed by two admissions")
            by_pid[pid] = p
        by_claim, replied = {}, set()
        for row in coord:
            if row["action"] != "Reply":
                continue
            claim_op, pid = row["obs"]["claims"][0]
            if pid not in by_pid:
                raise Malformed(f"Reply of {row['obs']['op']}: identifier {pid} admitted by none")
            if row["obs"]["op"] in replied or claim_op in by_claim:
                raise Malformed(f"Reply of {row['obs']['op']}: an operation replied twice")
            replied.add(row["obs"]["op"])
            by_claim[claim_op] = by_pid[pid]

        def sequence(where: str, value: int) -> int:
            if value == 0:
                return 0
            if value <= offset:
                raise Malformed(f"{where}: sequence {value} precedes the start")
            return value - offset

        rows = {}
        for actor, rows_of in trace.actors.items():
            for index, row in enumerate(rows_of, 1):
                obs, where = row["obs"], f"{actor} {row['action']} {index}"
                fields = {"p": 0, "pid": obs.get("pid", 0)}
                if row["action"] == "Admit":
                    fields["p"] = admits.index(row) + 1
                elif row["action"] == "Reply":
                    fields["p"] = by_claim[obs["claims"][0][0]]
                    fields["pid"] = obs["claims"][0][1]
                elif obs.get("claims"):
                    claim_op, fields["pid"] = obs["claims"][0]
                    if claim_op not in by_claim:
                        raise Malformed(f"{where}: claim {claim_op} of no reply")
                    fields["p"] = by_claim[claim_op]
                elif row["action"] == "Apply":
                    if obs["claim"] not in by_claim:
                        raise Malformed(f"{where}: claim {obs['claim']} of no reply")
                    fields["p"] = by_claim[obs["claim"]]
                for key in ("dirty", "acked"):
                    if key in obs:
                        fields[key] = sequence(where, obs[key])
                rows[(actor, index)] = fields
        return rows

    def check_trace(trace) -> None:
        if set(trace.actors) != {COORD, SHARD}:
            raise Malformed(f"actors {sorted(trace.actors)}, not coord and dshard")
        for actor, rows in trace.actors.items():
            for row in rows:
                if (row["action"] in _COORD_LABELS) != (actor == COORD):
                    raise Malformed(f"{actor}: {row['action']} is not a step of this actor")
        coord = trace.actors[COORD]
        if coord[0]["action"] != "Start" or sum(r["action"] == "Start" for r in coord) != 1:
            raise Malformed("the coordinator's first record is not its one Start")
        start = coord[0]["obs"]
        if not (
            start["dirty"] >= 1
            and start["acked"] == start["dirty"]
            and start["eligible"]
            and start["inflight"] == 0
            and start["used"] == []
        ):
            raise Malformed(f"Start {start}: not a published lease with no row")
        admits = sum(row["action"] == "Admit" for row in coord)
        if admits != trace.scope["publications"]:
            raise Malformed(f"{admits} admissions, not the scope's {trace.scope['publications']}")
        # A lane is FIFO: each side's n-th record of it names its n-th message.
        for actor, rows in trace.actors.items():
            for side in ("send", "recv"):
                numbers = [int(row[side].split(":")[1]) for row in rows if side in row]
                if numbers != list(range(1, len(numbers) + 1)):
                    raise Malformed(f"{actor}: lane {side}s numbered {numbers}, not 1..n")
        # One shard: every lane record names the same owner.
        owners = {
            row["shard"]
            for rows in trace.actors.values()
            for row in rows
            if row["action"] in ("Send", "Recv")
        }
        if len(owners) > 1:
            raise Malformed(f"lane records of shards {sorted(owners)}: the scope has one")
        # Every operation of one store incarnation and epoch.
        runs = set()
        for rows in trace.actors.values():
            for row in rows:
                obs = row["obs"]
                found = [obs.get("op"), obs.get("claim")]
                found += [item[0] for item in obs.get("claims", [])]
                for value in found:
                    if value is not None:
                        parts = value.split(":")
                        runs.add((parts[0], parts[2]))
        if len(runs) > 1:
            raise Malformed(f"operations of {len(runs)} store incarnations or epochs")
        for value in coord[-1]["obs"]["received"]:
            if value > admits:
                raise Malformed(f"End received {value}, not a publication of the run")
        numbering(trace)
        # An admission that read an acknowledged sequence other than the
        # start's follows the publication of that sequence.
        published = {}
        for index, row in enumerate(trace.actors[SHARD], 1):
            if row["action"] == "Publish":
                published.setdefault(row["obs"]["acked"], []).append((SHARD, index))
        for index, row in enumerate(coord, 1):
            if row["action"] != "Admit" or row["obs"]["acked"] == start["acked"]:
                continue
            sources = published.get(row["obs"]["acked"], [])
            if len(sources) != 1:
                raise Malformed(
                    f"Admit {index} read acked {row['obs']['acked']}, published "
                    f"{len(sources)} times in the trace"
                )
            trace.after[(COORD, index)].add(sources[0])

    def record(row: dict, after: set, fields: dict, payloads: dict) -> str:
        obs = row["obs"]
        values = {
            "label": row["action"],
            "after": after,
            "p": fields["p"],
            "pid": fields["pid"],
            "dirty": fields.get("dirty", -1),
            "acked": fields.get("acked", -1),
            "eligible": obs.get("eligible", False),
            "inflight": obs.get("inflight", -1),
            "used": set(obs.get("used", [])),
            "outcome": obs.get("outcome", ""),
            "mine": obs.get("mine", False),
            "released": obs.get("released", False),
            "received": tuple(payloads.get(value, 0) for value in obs.get("received", [])),
        }
        return "[" + ", ".join(f"{key} |-> {ct._tla(value)}" for key, value in values.items()) + "]"

    def data(trace, coverage: bool) -> str:
        numbered = numbering(trace)
        index = {}
        for actor, rows_of in trace.actors.items():
            for position, row in enumerate(rows_of, 1):
                index[id(row)] = (actor, position)
        # The payload of publication p is the byte p.
        payloads = {p: p for p in range(1, trace.scope["publications"] + 1)}

        def render(row):
            key = index[id(row)]
            return record(row, set(trace.after[(key[0], key[1])]), numbered[key], payloads)

        return ct._recs(trace, render) + ct._coverage(trace, coverage)

    def constants(trace) -> str:
        scope = trace.scope
        return (
            f"    N = {scope['publications']}\n"
            f"    Ids = {ct._tla(set(range(1, IDS + 1)))}\n"
            f"    Cap = {scope['cap']}\n"
            "    Unknown = FALSE\n"
            "    Replay = FALSE\n"
            "    ForeignIds = FALSE\n"
            "    PublishWaits = TRUE\n"
            "    HoldBehind = TRUE\n"
            "    ScanGate = TRUE\n"
            "    NotifyAfterStep = TRUE\n"
            '    Mutation = "none"\n'
        )

    label = ct._label
    lane = "lane"
    family = ct.Family(
        directory=ct.MODELS / "inline-lease",
        model="MInlineLease",
        trace_module="MInlineLeaseTrace",
        scope={
            "receive_maximum": 1,
            "cap": 2,
            "shards": [1, 2],
            "from": "the subscriber's lease published with no row, its shard's lane drained",
            "to": "every publication read and acknowledged, the lease holding no identifier",
            "order": ct.REAL_THREADS,
        },
        variants=(
            {"run": "lease-inline-claims", "publications": 2, "planted": "none"},
            {"run": "lease-inline-claims", "publications": 3, "planted": "skip-cap-check"},
        ),
        labels={
            "Start": label(COORD, "dirty acked eligible inflight used"),
            "Admit": label(COORD, "pid dirty acked"),
            "Reply": label(COORD, "op outcome batch claims"),
            "Send": label(COORD, "msg mine claims", shard=True, send=lane),
            "End": label(COORD, "dirty acked eligible inflight used received"),
            "Recv": label(SHARD, "msg mine claims", shard=True, recv=lane),
            "Apply": label(SHARD, "claim pid"),
            "Emit": label(SHARD, "pid"),
            "Ack": label(SHARD, "pid released"),
            "Publish": label(SHARD, "acked inflight used"),
        },
        unsupported={
            "Unreserved": "an admission stored for the session is outside the scope",
            "MarkIneligible": "a stored admission is outside the scope",
            "Rollback": "a claim given back is outside the scope",
            "ApplyUndone": "a step of a claim that emitted and was not applied is no model step",
        },
        terminal="End",
        terminal_actor=COORD,
        mandatory=lambda _scope: MANDATORY,
        invariants=(
            "TypeOK",
            "UniqueIds",
            "InOrder",
            "NoDuplicate",
            "TerminalDelivered",
            "TerminalEligible",
        ),
        check_obs=check_obs,
        check_trace=check_trace,
        data=data,
        constants=constants,
    )
    run = "lease-inline-claims"
    recorded = {
        "lease.ndjson": ct.Fixture(
            "inline-lease",
            {"run": run, "publications": 2, "planted": "none"},
            "accepted",
            stable=False,
        ),
        "lease-skip-cap-check.ndjson": ct.Fixture(
            "inline-lease",
            {"run": run, "publications": 3, "planted": "skip-cap-check"},
            "model-refused",
            stable=False,
        ),
    }
    return family, family.directory / "trace", recorded, ("lease_records",)
