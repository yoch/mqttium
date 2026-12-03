"""The trace family ``group-commit`` of ``check_trace.py`` (MGroupCommit).

One group of the writer with two delivery shard lanes on a fresh SQLite
store, recorded from replay R3's ``r3_records_*`` tests
(``crates/mqttiumd/src/writer/stepped_tests.rs``); its design is in
``models/group-commit/README.md``, section "Trace check". ``register`` is
given the checker's module and returns the family, its kept fixtures and
the filter of the tests that record them.
"""

from __future__ import annotations

import re

NAME = "group-commit"
_REPLIES = ("committed", "rejected", "unknown", "other")
_RECEIPTS = ("committed", "rejected", "none", "other", "unreadable")
_DECISIONS = ("committed", "rejected", "fenced")
_MANDATORY = frozenset(
    {
        "Begin",
        "Accept",
        "Recognised",
        "Refuse",
        "MemberUndo",
        "MemberReject",
        "Decide",
        "Commit",
        "Release",
        "TwoOwners",
        "Finish",
    }
)
_ONCE = ("GroupFormed", "StoreCall", "StoreReturned")
# R3's inputs, each submission as (owner lane, effect owner:sequence,
# operation owner:sequence, client): gc-c then gc-a on the coordinator, gc-a
# twice by one operation on shard 1, gc-b on shard 2.
# R3's submissions in the order the stepped replay makes them
# (`writer::stepped_tests::r3_recorded`): (lane, (owner, effect sequence),
# (owner, operation sequence), client).
_R3_INPUTS = (
    (0, (0, 1), (0, 1), "gc-c"),
    (0, (0, 2), (0, 2), "gc-a"),
    (1, (1, 1), (1, 1), "gc-a"),
    (1, (1, 2), (1, 1), "gc-a"),
    (2, (2, 1), (2, 1), "gc-b"),
)


def register(ct):
    effect_pattern = re.compile(rf"({ct._POSITIVE}):({ct._CANONICAL}):({ct._POSITIVE})")

    def effect(where: str, value) -> str:
        """``<epoch>:<owner>:<sequence>``, each a canonical integer of at
        most 64 bits."""
        found = effect_pattern.fullmatch(value) if isinstance(value, str) else None
        if not found or any(int(part) > ct._U64 for part in found.groups()):
            raise ct.Malformed(f"{where}: not an effect: {value!r}")
        return value

    def lane(family, where: str, value) -> int:
        if type(value) is not int or value not in family.scope["lanes"]:
            raise ct.Malformed(f"{where}: not a lane of the scope: {value!r}")
        return value

    def choice(where: str, value, allowed) -> str:
        if value not in allowed or not isinstance(value, str):
            raise ct.Malformed(f"{where}: {value!r}")
        return value

    def listed(where: str, value) -> list:
        if not isinstance(value, list):
            raise ct.Malformed(f"{where}: not a list: {value!r}")
        return value

    def check_obs(family, where: str, action: str, obs: dict) -> None:
        for key, value in obs.items():
            here = f"{where}: {action}.{key}"
            if key == "effect":
                effect(here, value)
            elif key == "op":
                ct._operation(here, value)
            elif key == "client":
                ct._identity(here, value)
            elif key == "lane":
                lane(family, here, value)
            elif key == "reply":
                choice(here, value, _REPLIES)
            elif key == "members":
                if not listed(here, value):
                    raise ct.Malformed(f"{here}: an empty group")
                for item in value:
                    if not isinstance(item, list) or len(item) != 3:
                        raise ct.Malformed(f"{here}: not a member: {item!r}")
                    lane(family, here, item[0])
                    effect(here, item[1])
                    ct._operation(here, item[2])
            elif key == "answers":
                for item in listed(here, value):
                    choice(here, item, _REPLIES)
            elif key == "wrote":
                for item in listed(here, value):
                    ct._bool(here, item)
            elif key == "receipts":
                for item in listed(here, value):
                    choice(here, item, _RECEIPTS)
            elif key == "decisions":
                for item in listed(here, value):
                    if not isinstance(item, list) or len(item) != 3:
                        raise ct.Malformed(f"{here}: not a decision: {item!r}")
                    ct._operation(here, item[0])
                    choice(here, item[1], _DECISIONS)
                    if item[2] != "none":
                        ct._identity(here, item[2])
                named = [item[0] for item in value]
                if len(set(named)) != len(named):
                    raise ct.Malformed(f"{here}: an operation decided twice: {value!r}")
            elif key == "sessions":
                ct._bindings(here, value)
            elif key in ("incarnation", "epoch"):
                ct._count(here, value)
            else:
                raise ct.Malformed(f"{here}: unknown observation")
        if action == "StoreReturned" and not (
            len(obs["answers"]) == len(obs["wrote"]) == len(obs["receipts"])
        ):
            raise ct.Malformed(f"{where}: answers, wrote and receipts of different lengths")

    def lane_of(row: dict) -> int:
        """The owner lane of a record: 0 for the coordinator, the shard's
        number for a shard, the observed lane for the writer's release."""
        if row["actor"] == "coord":
            return 0
        if "shard" in row:
            return row["shard"]
        return row["obs"].get("lane", -1)

    def operations(obs: dict) -> list[str]:
        named = [obs["op"]] if "op" in obs else []
        named += [item[2] for item in obs.get("members", [])]
        named += [item[0] for item in obs.get("decisions", [])]
        named += [item[2] for item in obs.get("sessions", []) if item[2] != "none"]
        return named

    def effects(obs: dict) -> list[str]:
        named = [obs["effect"]] if "effect" in obs else []
        named += [item[1] for item in obs.get("members", [])]
        return named

    def ordered(trace) -> list[dict]:
        return sorted((row for rows in trace.actors.values() for row in rows), key=lambda r: r["ord"])

    def check_trace(trace) -> None:
        rows = ordered(trace)
        for label in _ONCE:
            count = sum(row["action"] == label for row in rows)
            if count != 1:
                raise ct.Malformed(f"{count} records {label}: the scope is one group")
        settled = trace.actors[trace.family.terminal_actor][-1]["obs"]
        run = (settled["incarnation"], settled["epoch"])
        for row in rows:
            obs = row["obs"]
            # Every identity of the run's store, before anything is numbered.
            for op in operations(obs):
                incarnation, owner, epoch, _ = (int(part) for part in op.split(":"))
                if (incarnation, epoch) != run:
                    raise ct.Malformed(
                        f"{row['action']}: operation {op} of another store incarnation or "
                        f"epoch than the run's {run}"
                    )
                if owner not in trace.family.scope["lanes"]:
                    raise ct.Malformed(f"{row['action']}: operation {op} of no owner lane")
            for named in effects(obs):
                epoch, owner, _ = (int(part) for part in named.split(":"))
                if epoch != run[1]:
                    raise ct.Malformed(
                        f"{row['action']}: effect {named} of another epoch than the run's"
                    )
                if owner not in trace.family.scope["lanes"]:
                    raise ct.Malformed(f"{row['action']}: effect {named} of no owner lane")
            # An owner submits its own operations and effects, on its lane.
            if row["action"] in ("Submit", "ShardSubmit"):
                owner = lane_of(row)
                if int(obs["op"].split(":")[1]) != owner or int(obs["effect"].split(":")[1]) != owner:
                    raise ct.Malformed(
                        f"{row['action']}: {obs['op']} / {obs['effect']} not of lane {owner}"
                    )
            for item in obs.get("members", []):
                if int(item[2].split(":")[1]) != item[0] or int(item[1].split(":")[1]) != item[0]:
                    raise ct.Malformed(f"GroupFormed: member {item} not of its lane")
            clients = [obs["client"]] if "client" in obs else []
            clients += [item[0] for item in obs.get("sessions", [])]
            clients += [item[2] for item in obs.get("decisions", []) if item[2] != "none"]
            for client in clients:
                if client not in trace.family.scope["clients"]:
                    raise ct.Malformed(
                        f"{row['action']}: client {client!r} beyond the scope's "
                        f"{trace.family.scope['clients']}"
                    )
        inputs = [
            (
                lane_of(row),
                tuple(int(part) for part in row["obs"]["effect"].split(":")[1:]),
                tuple(int(part) for part in row["obs"]["op"].split(":")[1::2]),
                row["obs"]["client"],
            )
            for row in rows
            if row["action"] in ("Submit", "ShardSubmit")
        ]
        if tuple(inputs) != _R3_INPUTS:
            raise ct.Malformed(f"submissions {inputs}, not R3's {list(_R3_INPUTS)} in its order")
        group = next(row for row in rows if row["action"] == "GroupFormed")["obs"]["members"]
        if len(group) < 2:
            raise ct.Malformed("GroupFormed: a group of one is `apply`, not this model")
        first = group[0][2]
        seen = set()
        for item in group:
            if item[2] in seen and item[2] != first:
                raise ct.Malformed(
                    f"GroupFormed: {item[2]} presented twice, not member 1's operation: "
                    "beyond the model (Repeats)"
                )
            seen.add(item[2])

    def numbering(trace):
        ops: dict[str, int] = {}
        effs: dict[str, int] = {}
        sessions: dict[str, int] = {}
        for row in ordered(trace):
            for op in operations(row["obs"]):
                ops.setdefault(op, len(ops) + 1)
            for named in effects(row["obs"]):
                effs.setdefault(named, len(effs) + 1)
            for item in row["obs"].get("sessions", []):
                sessions.setdefault(item[1], len(sessions) + 1)
        clients = {client: number for number, client in enumerate(trace.scope["clients"], 1)}
        return ops, effs, sessions, clients

    def record(row: dict, ops, effs, sessions, clients) -> str:
        obs = row["obs"]
        fields = {
            "label": row["action"],
            "ord": row["ord"],
            "lane": lane_of(row),
            "effect": effs[obs["effect"]] if "effect" in obs else -1,
            "op": ops[obs["op"]] if "op" in obs else -1,
            "client": clients[obs["client"]] if "client" in obs else -1,
            "reply": obs.get("reply", ""),
            "members": tuple(
                (item[0], effs[item[1]], ops[item[2]]) for item in obs.get("members", [])
            ),
            "answers": tuple(obs.get("answers", [])),
            "wrote": tuple(int(item) for item in obs.get("wrote", [])),
            "receipts": tuple(obs.get("receipts", [])),
            "decisions": {
                (ops[op], state, 0 if client == "none" else clients[client])
                for op, state, client in obs.get("decisions", [])
            },
            "sessions": {
                (clients[client], sessions[session], 0 if opener == "none" else ops[opener])
                for client, session, opener in obs.get("sessions", [])
            },
        }
        return "[" + ", ".join(f"{key} |-> {ct._tla(value)}" for key, value in fields.items()) + "]"

    def group_of(trace) -> list:
        return next(row for row in ordered(trace) if row["action"] == "GroupFormed")["obs"][
            "members"
        ]

    def data(trace, coverage: bool) -> str:
        ops, effs, sessions, clients = numbering(trace)
        owners = tuple(item[0] for item in group_of(trace))
        return (
            ct._recs(trace, lambda row: record(row, ops, effs, sessions, clients))
            + f"Lanes == {ct._tla(set(trace.scope['lanes']))}\n"
            + f"Effects == 1..{len(effs)}\n"
            + f"TraceOps == 1..{len(ops)}\n"
            + f"TOwner == {ct._tla(owners)}\n"
            + ct._coverage(trace, coverage)
        )

    def constants(trace) -> str:
        group = group_of(trace)
        repeats = {i for i, item in enumerate(group, 1) if i > 1 and item[2] == group[0][2]}
        return (
            f"    NumMembers = {len(group)}\n"
            f"    Repeats = {ct._tla(repeats)}\n"
            "    Settled = {}\n"
            "    Faults = FALSE\n"
            '    Mutation = "none"\n'
            "    Owner <- TOwner\n"
        )

    owner_obs = "effect op client"
    family = ct.Family(
        directory=ct.MODELS / "group-commit",
        model="MGroupCommit",
        trace_module="MGroupCommitTrace",
        scope={
            "shards": [1, 2],
            "lanes": [0, 1, 2],
            "clients": ["gc-a", "gc-b", "gc-c"],
            "store": "sqlite",
            "group": 64,
            "replay": "r3-group-commit-trace",
            "from": "the stepped writer booted on a fresh store, no pass ran",
            "to": "every answer received, the store read from its file",
            "order": "one thread: emission order",
        },
        variants=({"planted": "none"}, {"planted": "answer-before-commit"}),
        labels={
            "Submit": ct._label("coord", owner_obs),
            "ShardSubmit": ct._label("shard", owner_obs, shard=True),
            "GroupFormed": ct._label("writer", "members"),
            "StoreCall": ct._label("writer"),
            "StoreReturned": ct._label("writer", "answers wrote receipts"),
            "Release": ct._label("writer", "lane effect op reply"),
            "Received": ct._label("coord", "effect op reply"),
            "ShardReceived": ct._label("shard", "effect op reply", shard=True),
            "Reopened": ct._label("store", "decisions sessions incarnation epoch"),
        },
        unsupported={
            "GroupAppliedApart": "a group the store refused, applied one command at a time, "
            "is not in the scope",
            "ReleaseOther": "a reply other than a store answer is not in the scope",
        },
        terminal="Reopened",
        terminal_actor="store",
        mandatory=lambda _scope: _MANDATORY,
        invariants=(
            "TypeOK",
            "AckAfterCommit",
            "NothingReleasedInTransaction",
            "GroupAtomic",
            "CrashBeforeCommitLosesGroup",
            "CommitFailureSaysNothingCertain",
            "UncertainCommitSaysNothingCertain",
            "ReconciledFromDisk",
            "NoSecondEffect",
            "NoPartialMemberCommitted",
            "RefusalIsolated",
        ),
        check_obs=check_obs,
        check_trace=check_trace,
        data=data,
        constants=constants,
    )
    replay = "r3-group-commit-trace"
    recorded = {
        "r3.ndjson": ct.Fixture(NAME, {"replay": replay, "planted": "none"}, "accepted"),
        "r3-answer-before-commit.ndjson": ct.Fixture(
            NAME, {"replay": replay, "planted": "answer-before-commit"}, "model-refused"
        ),
    }
    return family, family.directory / "trace", recorded, ("r3_records",)
