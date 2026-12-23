"""The trace family ``inline-lease``: MInlineLease, real threads.

Registered by ``check_trace.py``; its design is in
``models/inline-lease/README.md``, "Trace check". The run
(``runtime_tests::sharded_lease::lease_trace``) has the test thread as the
coordinator and the subscriber, and the subscriber's delivery shard on its
own thread, which records for the run its pool names and hands its buffer
over at its exit. Records are ordered across threads only by the
coordinator's lane to the shard (``lane<owner>:<n>``), by the subscriber's
PUBACKs (``puback<id>``) and by the publication of an acknowledged
sequence an admission read.
"""

from __future__ import annotations

import json
import re
from types import ModuleType

COORD, SHARD = "coord", "dshard"
_COORD_LABELS = frozenset(
    {"Start", "Admit", "Submit", "Durable", "Reply", "Send", "Read", "Puback", "End"}
)
_MESSAGES = frozenset(
    {
        "Attach",
        "Detach",
        "Retire",
        "Access",
        "Qos0Hold",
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
_DELIVERY = re.compile(rf"{_N}:{_N}:{_N}:{_N}/(?:0|[1-9][0-9]{{0,9}})")
_SESSION = re.compile(r"[1-9][0-9]{0,19}")
_MAX = 2**64 - 1
IDS = 4

MANDATORY = frozenset(
    {
        "Start",
        "Admit",
        "Submit",
        "Durable",
        "Reply",
        "CoordSend",
        "Recv",
        "ApplyInline",
        "Emit",
        "Read",
        "Puback",
        "PubackRecv",
        "Ack",
        "AckReleased",
        "End",
    }
)


def repaired(text: str) -> str:
    """The planted run without its third publication: the decision the
    planted defect took, undone, with everything it caused."""
    lines = [json.loads(line) for line in text.splitlines()]
    header, records = lines[0], lines[1:]
    third = [row for row in records if row["action"] == "Submit"][2]["obs"]
    op, pid, deliv = third["claims"][0]
    admits = [row for row in records if row["action"] == "Admit"]
    drop = {id(admits[2])}
    for row in records:
        obs = row["obs"]
        if (
            obs.get("op") == op
            or [op, pid, deliv] in obs.get("claims", [])
            or obs.get("claim") == op
            or (
                row["action"] in ("Emit", "Read", "Puback", "PubackRecv", "Ack")
                and obs["pid"] == pid
            )
        ):
            drop.add(id(row))
    kept = [row for row in records if id(row) not in drop]
    for actor in {row["actor"] for row in kept}:
        mine = [row for row in kept if row["actor"] == actor]
        for seq, row in enumerate(mine):
            row["seq"], row["ord"] = seq, seq + 1
        for side in ("send", "recv"):
            lanes = [row for row in mine if side in row and row[side].startswith("lane")]
            for n, row in enumerate(lanes, 1):
                row[side] = f"{row[side].split(':')[0]}:{n}"
    header["scope"].update(publications=2, planted="none")
    return "\n".join(json.dumps(row) for row in [header, *kept]) + "\n"


def register(ct: ModuleType):
    Malformed = ct.Malformed

    def operation(where: str, value) -> str:
        if not isinstance(value, str) or not _OPERATION.fullmatch(value):
            raise Malformed(f"{where}: not an operation identity: {value!r}")
        parts = [int(part) for part in value.split(":")]
        if any(part > _MAX for part in parts) or parts[3] == 0:
            raise Malformed(f"{where}: not an operation identity: {value!r}")
        return value

    def delivery(where: str, value) -> str:
        if not isinstance(value, str) or not _DELIVERY.fullmatch(value):
            raise Malformed(f"{where}: not a delivery identity: {value!r}")
        head, index = value.split("/")
        operation(where, head)
        if int(index) > 2**32 - 1:
            raise Malformed(f"{where}: not a delivery identity: {value!r}")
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
            if not isinstance(item, list) or len(item) != 3:
                raise Malformed(f"{where}: not a claim: {item!r}")
            operation(where, item[0])
            packet_id(where, item[1])
            delivery(where, item[2])

    def session(where: str, value) -> None:
        if not isinstance(value, str) or not _SESSION.fullmatch(value) or int(value) > _MAX:
            raise Malformed(f"{where}: not a session: {value!r}")

    def check_obs(family, where: str, action: str, obs: dict) -> None:
        for key, value in obs.items():
            here = f"{where}: {action}.{key}"
            if key == "pid" or (key == "cleared" and value != 0):
                packet_id(here, value)
            elif key == "cleared":
                pass
            elif key in ("dirty", "acked", "inflight", "cap", "shard"):
                ct._count(here, value)
                if value > _MAX:
                    raise Malformed(f"{here}: {value!r}")
            elif key in ("eligible", "published", "had", "decremented"):
                ct._bool(here, value)
            elif key in ("committed", "inserted"):
                if value is not True:
                    # Only an outcome read and committed, and a row the
                    # claim inserted, are in the scope.
                    raise Malformed(f"{here}: {value!r}: outside the scope")
            elif key == "used":
                identifiers(here, value)
            elif key == "payload":
                if type(value) is not int or not 1 <= value <= 255:
                    raise Malformed(f"{here}: {value!r}")
            elif key in ("op", "claim"):
                operation(here, value)
            elif key == "batch":
                if value != "none":
                    operation(here, value)
            elif key == "delivery":
                delivery(here, value)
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
            elif key == "to":
                if not isinstance(value, list):
                    raise Malformed(f"{here}: {value!r}")
                for item in value:
                    session(here, item)
                if value != sorted(set(value), key=int):
                    raise Malformed(f"{here}: sessions not distinct and ascending: {value!r}")
            elif key == "session":
                session(here, value)
            else:
                raise Malformed(f"{here}: unknown observation")
        if action == "Reply" and (len(obs["claims"]) != 1 or obs["batch"] != obs["op"]):
            raise Malformed(
                f"{where}: Reply of {obs['op']} with batch {obs['batch']} and claims "
                f"{obs['claims']!r}: not one inline claim of its admission"
            )
        if action == "Submit" and len(obs["claims"]) != 1:
            raise Malformed(f"{where}: Submit of {obs['op']} without one inline claim")
        if action in ("Reply", "Submit") and obs["claims"][0][0] != obs["op"]:
            raise Malformed(f"{where}: {action} of {obs['op']} with a claim of another operation")

    def numbering(trace) -> dict:
        """The publication of each record, numbered by the order of the
        submitted admissions; the lease sequences renumbered from the
        start; whether a lane message concerns the traced session."""
        coord = trace.actors[COORD]
        traced = coord[0]["obs"]["session"]
        offset = coord[0]["obs"]["dirty"] - 1
        submits = [row for row in coord if row["action"] == "Submit"]
        by_claim, by_op = {}, {}
        for p, row in enumerate(submits, 1):
            claim = tuple(row["obs"]["claims"][0])
            if row["obs"]["op"] in by_op or claim[1] in {c[1] for c in by_claim}:
                raise Malformed(f"Submit {p}: an operation or identifier submitted twice")
            by_op[row["obs"]["op"]] = p
            by_claim[claim] = p

        def sequence(where: str, value: int) -> int:
            if value == 0:
                return 0
            if value <= offset:
                raise Malformed(f"{where}: sequence {value} precedes the start")
            return value - offset

        admits = [row for row in coord if row["action"] == "Admit"]
        rows = {}
        for actor, rows_of in trace.actors.items():
            for index, row in enumerate(rows_of, 1):
                obs, where = row["obs"], f"{actor} {row['action']} {index}"
                fields = {"p": 0, "pid": obs.get("pid", 0), "mine": False}
                action = row["action"]
                if action == "Admit":
                    fields["p"] = admits.index(row) + 1
                elif action in ("Submit", "Durable", "Reply"):
                    if obs["op"] not in by_op:
                        raise Malformed(f"{where}: operation {obs['op']} was not submitted")
                    fields["p"] = by_op[obs["op"]]
                    if "claims" in obs:
                        claim = tuple(obs["claims"][0])
                        if by_claim.get(claim) != fields["p"]:
                            raise Malformed(
                                f"{where}: claim {list(claim)} is not the submitted one"
                            )
                        fields["pid"] = claim[1]
                elif action in ("Send", "Recv"):
                    fields["mine"] = traced in obs["to"]
                    if fields["mine"]:
                        if obs["msg"] != "InlineCommitted":
                            raise Malformed(
                                f"{where}: {action} of {obs['msg']} for the session: "
                                "outside the scope"
                            )
                        if len(obs["claims"]) != 1:
                            raise Malformed(f"{where}: {action} claims {obs['claims']!r}")
                        claim = tuple(obs["claims"][0])
                        if claim not in by_claim:
                            raise Malformed(f"{where}: claim {list(claim)} was not submitted")
                        fields["p"], fields["pid"] = by_claim[claim], claim[1]
                    elif obs["claims"]:
                        raise Malformed(f"{where}: claims of the session in another's message")
                elif action == "Apply":
                    claim = (obs["claim"], obs["pid"], obs["delivery"])
                    if claim not in by_claim:
                        raise Malformed(f"{where}: claim {list(claim)} was not submitted")
                    fields["p"] = by_claim[claim]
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
        # The traced session's shard, by the pool's placement
        # (`ShardPool::shard_index`, owners 1..K).
        shards = trace.scope["shards"]
        expected = int(start["session"]) % len(shards) + 1
        if start["shard"] != expected:
            raise Malformed(
                f"Start: session {start['session']} on shard {start['shard']}, not {expected}"
            )
        for rows in trace.actors.values():
            for row in rows:
                if "shard" in row and row["shard"] != expected:
                    raise Malformed(f"{row['action']} on shard {row['shard']}, not {expected}")
        for action in ("Admit", "Submit"):
            count = sum(row["action"] == action for row in coord)
            if count != trace.scope["publications"]:
                raise Malformed(
                    f"{count} records {action}, not the scope's {trace.scope['publications']}"
                )
        # A lane is FIFO: each side's n-th record of it names its n-th
        # message, and both ends of an edge observed the same message.
        for actor, rows in trace.actors.items():
            for side in ("send", "recv"):
                numbers = [
                    int(row[side].split(":")[1])
                    for row in rows
                    if side in row and row[side].startswith("lane")
                ]
                if numbers != list(range(1, len(numbers) + 1)):
                    raise Malformed(f"{actor}: lane {side}s numbered {numbers}, not 1..n")
        sent = {row["send"]: row for row in coord if "send" in row}
        # Every message of the lane is received within the run: the driver
        # reads the shard's answer to its last one.
        received = {row["recv"] for row in trace.actors[SHARD] if "recv" in row}
        lost = sorted(name for name in sent if name.startswith("lane") and name not in received)
        if lost:
            raise Malformed(f"lane messages {lost} sent and never received")
        for row in trace.actors[SHARD]:
            if "recv" in row and row["recv"].startswith("lane") and row["recv"] in sent:
                other = sent[row["recv"]]
                if json.dumps(other["obs"], sort_keys=True) != json.dumps(
                    row["obs"], sort_keys=True
                ):
                    raise Malformed(f"{row['recv']}: received {row['obs']}, sent {other['obs']}")
        # Every reply follows the durable outcome read for its operation.
        read = set()
        for row in coord:
            if row["action"] == "Durable":
                read.add(row["obs"]["op"])
            elif row["action"] == "Reply" and row["obs"]["op"] not in read:
                raise Malformed(f"Reply of {row['obs']['op']} without its durable outcome read")
        # Every operation of one store incarnation and epoch.
        runs = set()
        for rows in trace.actors.values():
            for row in rows:
                obs = row["obs"]
                found = [obs.get("op"), obs.get("claim"), obs.get("delivery")]
                found += [item[0] for item in obs.get("claims", [])]
                found += [item[2] for item in obs.get("claims", [])]
                for value in found:
                    if value is not None and value != "none":
                        parts = value.split("/")[0].split(":")
                        runs.add((parts[0], parts[2]))
        if len(runs) > 1:
            raise Malformed(f"operations of {len(runs)} store incarnations or epochs")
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

    def record(row: dict, after: set, fields: dict) -> str:
        obs = row["obs"]
        values = {
            "label": row["action"],
            "after": after,
            "p": fields["p"],
            "pid": fields["pid"],
            "mine": fields["mine"],
            "dirty": fields.get("dirty", -1),
            "acked": fields.get("acked", -1),
            "cap": obs.get("cap", -1),
            "eligible": obs.get("eligible", False),
            "inflight": obs.get("inflight", -1),
            "used": set(obs.get("used", [])),
            "outcome": obs.get("outcome", ""),
            "committed": obs.get("committed", False) is True,
            "payload": obs.get("payload", 0),
            "published": obs.get("published", False),
            "cleared": obs.get("cleared", 0),
            "had": obs.get("had", False),
            "decremented": obs.get("decremented", False),
        }
        return "[" + ", ".join(f"{key} |-> {ct._tla(value)}" for key, value in values.items()) + "]"

    def data(trace, coverage: bool) -> str:
        numbered = numbering(trace)
        index = {}
        for actor, rows_of in trace.actors.items():
            for position, row in enumerate(rows_of, 1):
                index[id(row)] = (actor, position)

        def render(row):
            key = index[id(row)]
            return record(row, set(trace.after[key]), numbered[key])

        return ct._recs(trace, render) + ct._coverage(trace, coverage)

    def constants(trace) -> str:
        scope = trace.scope
        return (
            f"    N = {scope['publications']}\n"
            f"    Ids = {ct._tla(set(range(1, IDS + 1)))}\n"
            f"    Cap = {scope['cap']}\n"
            f"    RM = {scope['receive_maximum']}\n"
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
    puback = re.compile(r"puback[1-9][0-9]{0,4}")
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
            "Start": label(COORD, "session shard dirty acked eligible inflight used"),
            "Admit": label(COORD, "pid dirty acked cap inflight"),
            "Submit": label(COORD, "op claims"),
            "Durable": label(COORD, "op committed"),
            "Reply": label(COORD, "op outcome batch claims"),
            "Send": label(COORD, "msg to claims", shard=True, send=lane),
            "Read": label(COORD, "pid payload"),
            "Puback": label(COORD, "pid", send=puback),
            "End": label(COORD, "dirty acked eligible inflight used"),
            "Recv": label(SHARD, "msg to claims", shard=True, recv=lane),
            "Apply": label(SHARD, "claim pid delivery inserted"),
            "Emit": label(SHARD, "pid"),
            "PubackRecv": label(SHARD, "pid", recv=puback),
            "Ack": label(SHARD, "pid published cleared had decremented"),
            "Publish": label(SHARD, "acked inflight used"),
        },
        unsupported={
            "Unreserved": "an admission stored for the session is outside the scope",
            "MarkIneligible": "a stored admission is outside the scope",
            "Rollback": "a claim given back is outside the scope",
            "Hold": "a committed claim held back is outside the scope",
            "Scan": "a read of the session's work in the store is outside the scope",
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

    def credit_planted(text: str) -> str | None:
        """The planted run is credited if its third reservation was taken
        with the room full, and the run without that decision is legal."""
        try:
            trace = ct.parse(text)
        except Malformed as malformed:
            return str(malformed)
        third = [row for row in trace.actors[COORD] if row["action"] == "Admit"][2]["obs"]
        if third["inflight"] < third["cap"]:
            return f"the third reservation read in_flight {third['inflight']}, cap {third['cap']}"
        verdict = ct.judge(repaired(text))
        if verdict.kind != "accepted":
            return f"without it the run is {verdict.kind}: {verdict.account}"
        return None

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
            credit=credit_planted,
        ),
    }
    return family, family.directory / "trace", recorded, ("lease_records",)
