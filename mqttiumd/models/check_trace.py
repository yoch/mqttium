"""Check a recorded runtime trace against its TLA+ model, fail-closed.

Run from ``mqttiumd/``::

    python models/check_trace.py models/shard-stop/trace/r2.ndjson
    python models/check_trace.py --expect model-refused \
      models/shard-stop/trace/r2-skip-redrain.ndjson
    python models/check_trace.py --record      # record R2 and R1 again, judge, compare

A trace (ADR 0072 §4) is NDJSON: a header ``{"schema": "mqttiumd-trace/v1",
"family", "scope"}``, then one record per step of an actor of the runtime,
built under the test-only feature ``model-trace`` (``src/model_trace.rs``).
These families are known, each with its trace specification under
``models/<family>/trace/`` and its design in the README of the model
("Trace check": scope, linearisation points, stutters, observations):
``shard-stop`` (MShardStop, recorded from replay R2) and
``session-open-batch`` (MSessionOpenBatch, recorded from replay R1 and its
refused control), and families kept in their own modules
(``models/trace_<family>.py``: ``group-commit``, MGroupCommit, recorded
from replay R3; ``disconnect-queue``, MDisconnectQueue, recorded from
fixture Q1 in ``net.rs``). These recorded runs are deterministic replays on one
thread: each record carries its emission ordinal ``ord``, and the trace is
followed in that order. A family kept in its own module registers itself
below (``trace_reactor_wake.py``: ``reactor-wake``, MWake). Its runs are on
real threads (scope ``order``: ``real threads: per-thread order and
synchronisation edges``): each record names its ``thread`` (one actor per
thread) and the lock sections ``sync`` it ran in; the only order between
threads is the one causes and consecutive sections of a lock give, and the
trace specification follows any interleaving they allow. Such a trace is
also ``malformed`` for a thread of two actors, ordinals not 1..n on a
thread, a lock's sections not 1..N, a section split over threads, or a
cycle; its fixtures are not the same text each time, and ``--record``
judges a fresh recording without comparing it with the kept one.

A trace gets one of five verdicts:

``malformed``
    refused by this script before TLC: an unknown schema or family, a scope
    other than the family's (its bounds, replay, start, end, order, and a
    run of the family with its planted defect), an unknown or unsupported
    label, a record without the fields its label requires or with others,
    an inconsistent observation, a per-actor sequence that is not 0, 1,
    2, ..., emission ordinals that are not 1..N, increasing along each
    actor and after each cause, a cause received that no other actor sent
    or sent twice, no terminal record or more than one; for shard-stop, lane messages not
    numbered 1, 2, ... on each side, more messages than the scope bounds,
    a shard named by anything but an integer of the scope, or no record of
    a shard of the scope; for session-open-batch, an operation or session
    id that is not a canonical 64-bit integer, an operation of another
    store incarnation, epoch or owner than the run's, a client that is not
    one of the scope's, or more operations than the model.
``model-refused``
    TLC ran to its end on the family's trace specification (for example
    ``MShardStopTrace.tla``) without coverage and found no legal execution
    of the model in the recorded order that consumes every record and ends
    in the observed terminal state, or found a safety invariant violated
    on the way.
``coverage-refused``
    that execution exists, but it does not witness every mandatory action
    of the family (TLC run again with coverage).
``accepted``
    both runs report exactly ``TraceNotAccepted`` violated.
``inconclusive``
    nothing was concluded: no Java, a TLC time-out, a process that did not
    exit normally or whose exit status does not match its report, output
    without TLC's final account, or an error of TLC.

``--expect VERDICT`` (default ``accepted``) succeeds only on that verdict;
an inconclusive check never satisfies it. ``--kept`` judges every kept
trace against its fixture, the one list of kept traces and their verdicts
(``ALL_RECORDED``, filled by each family's ``register``, the list
``--record`` compares with): of its family and run, with its verdict, and
credited; it fails too on a missing kept trace and on a ``.ndjson`` file
under a ``trace/`` directory that no family keeps. ``--kept --list``
prints the list. ``--record`` runs the replay
tests that record R2, its planted missing re-drain and its failed
``stopped`` record, and R1, its refused control and R1 under the runtime
that applies an undecided answer as a refusal (``cargo test -p mqttiumd
--lib --features model-trace,test-hooks -- r2_records r1_records``),
requires each fixture, by its file name, to be of its family and run
(replay, fault, planted defect) and to get its verdict, and requires the
traces byte-identical to those kept under ``models/shard-stop/trace/`` and
``models/session-open-batch/trace/``; ``--update`` rewrites the kept
traces, only once every fixture of both families got its verdict.

What an accepted trace shows: that recorded run, in its recorded order,
refines the model under these observations. Nothing about a branch no
recorded run took.

Standard library only; the pinned TLC jar is located by
``tools/formal/run_tlc.py``'s code.
"""

from __future__ import annotations

import argparse
import importlib
import importlib.util
import json
import os
import re
import shutil
import subprocess  # nosec B404 - runs cargo and the pinned TLC with fixed argv
import sys
import tempfile
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

MODELS = Path(__file__).resolve().parent
MQTTIUMD = MODELS.parent
REPOSITORY = MODELS.parents[1]

_SPEC = importlib.util.spec_from_file_location(
    "run_tlc", REPOSITORY / "tools" / "formal" / "run_tlc.py"
)
assert _SPEC is not None and _SPEC.loader is not None
run_tlc = importlib.util.module_from_spec(_SPEC)
sys.modules.setdefault("run_tlc", run_tlc)
_SPEC.loader.exec_module(run_tlc)

SCHEMA = "mqttiumd-trace/v1"
ACCEPTANCE = "TraceNotAccepted"
TIMEOUT_SECONDS = 600
VERDICTS = ("accepted", "model-refused", "coverage-refused", "malformed", "inconclusive")


@dataclass(frozen=True)
class Label:
    """What a record of this label carries besides actor, seq, ord and action."""

    actor: str | re.Pattern  # "coord", "writer", "shard", an actor or a pattern
    obs: frozenset[str]
    shard: bool = False
    kind: bool = False
    send: str | re.Pattern | None = None  # "lane", "exit", a fixed name or a pattern
    recv: str | re.Pattern | None = None
    # Real threads: the locks whose sections a record may run in.
    sync: frozenset[str] = frozenset()
    # The causes ("send", "recv") a record names only when its load read
    # the value the cause stands for; its family binds the two.
    optional: frozenset[str] = frozenset()


def _label(actor: str, obs: str = "", **rest) -> Label:
    return Label(actor, frozenset(obs.split()), **rest)


_SHARD_OBS = "inflight stopping"


@dataclass(frozen=True)
class Family:
    directory: Path
    model: str
    trace_module: str
    # The values of the header's scope every trace of the family has.
    scope: dict
    # The runs a trace may be of: each the values of the other keys of the
    # scope, the planted defect among them.
    variants: tuple[dict, ...]
    labels: dict[str, Label]
    unsupported: dict[str, str]
    terminal: str
    terminal_actor: str
    # The actions an accepted trace must witness, by run.
    mandatory: Callable[[dict], frozenset[str]]
    invariants: tuple[str, ...]
    # The family's own checks: of one record's observations, then of the
    # whole trace once its records are in order.
    check_obs: Callable[[Family, str, str, dict], None]
    check_trace: Callable[[Trace], None]
    # The generated data module's definitions and the TLC constants.
    data: Callable[[Trace, bool], str]
    constants: Callable[[Trace], str]
    debts: frozenset[str] = field(default_factory=frozenset)
    # Observations recorded and type-checked, but compared with nothing:
    # MShardStop has no cancellation.
    diagnostic: frozenset[str] = field(default_factory=frozenset)


RECORD_KEYS = frozenset({"actor", "seq", "ord", "action", "obs"})
# A record of a run on real threads also names its thread and the lock
# sections it ran in.
REAL_KEYS = frozenset({"thread", "sync"})
REAL_THREADS = "real threads: per-thread order and synchronisation edges"
_SECTION = re.compile(r"([a-z]+):([1-9][0-9]{0,9})")


class Malformed(Exception):
    """The trace is refused before TLC; the message says why."""


@dataclass(frozen=True)
class Verdict:
    kind: str
    account: str


@dataclass(frozen=True)
class TlcRun:
    """What one TLC process did: its exit status (None if it did not exit
    by itself), its output, and whether it was stopped at the time-out."""

    returncode: int | None
    output: str
    timed_out: bool = False


@dataclass
class Trace:
    family: Family
    scope: dict
    # Each actor's records, in the order of its sequence numbers.
    actors: dict[str, list[dict]]
    # Real threads: the records each record follows on other threads, by
    # (actor, 1-based index), from its causes and the lock sections.
    after: dict[tuple[str, int], set[tuple[str, int]]] = field(default_factory=dict)

    @property
    def real(self) -> bool:
        return self.scope.get("order") == REAL_THREADS


def _same(actual, expected) -> bool:
    """Equal and of the same JSON types (``true`` is not ``1``, ``2.0`` not ``2``)."""
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, list):
        return len(actual) == len(expected) and all(map(_same, actual, expected))
    return actual == expected


def _bool(where: str, value) -> bool:
    if not isinstance(value, bool):
        raise Malformed(f"{where}: not a boolean: {value!r}")
    return value


def _count(where: str, value) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise Malformed(f"{where}: not a count: {value!r}")
    return value


# The family shard-stop.


def _shard_stop_obs(family: Family, where: str, action: str, obs: dict) -> None:
    shards = family.scope["shards"]
    for key, value in obs.items():
        here = f"{where}: {action}.{key}"
        if key == "inflight":
            _count(here, value)
        elif key in ("stopping", "stop", "cancel_flag", "left_running", "stopped_journalled"):
            _bool(here, value)
        elif key == "debts":
            if not isinstance(value, dict) or set(value) != family.debts:
                raise Malformed(f"{here}: not the debts {sorted(family.debts)}")
            for debt, amount in value.items():
                if debt.endswith("_empty"):
                    _bool(f"{here}.{debt}", amount)
                else:
                    _count(f"{here}.{debt}", amount)
        elif key == "joined":
            if not isinstance(value, list) or any(
                type(item) is not int or item not in shards for item in value
            ):
                raise Malformed(f"{here}: {value!r}")
        elif key == "closed":
            if not isinstance(value, list) or any(
                not isinstance(item, list)
                or len(item) != 2
                or type(item[0]) is not int
                or item[0] not in shards
                or item[1] not in ("request", "control")
                for item in value
            ):
                raise Malformed(f"{here}: {value!r}")
        elif key == "exit_path":
            if value not in ("drained", "cancelled"):
                raise Malformed(f"{here}: {value!r}")
        elif key in ("exit", "result"):
            if value not in ("ok", "err"):
                raise Malformed(f"{here}: {value!r}")
        elif key == "outcome":
            if value not in ("clean", "incomplete"):
                raise Malformed(f"{here}: {value!r}")
        else:
            raise Malformed(f"{here}: unknown observation")
    if action == "CoordReport":
        clean = obs["stopped_journalled"] and obs["result"] == "ok"
        if (obs["outcome"] == "clean") != clean:
            raise Malformed(f"{where}: outcome {obs['outcome']} with {obs}")
    if action == "CoordJoinsDone" and obs["left_running"] != (set(obs["joined"]) != set(shards)):
        raise Malformed(f"{where}: left_running contradicts joined {obs['joined']}")


def _shard_stop_trace(trace: Trace) -> None:
    for shard in trace.family.scope["shards"]:
        if f"shard{shard}" not in trace.actors:
            raise Malformed(f"shard{shard}: no record of a shard of the scope")
    for shard in trace.family.scope["shards"]:
        for actor, side in (("coord", "send"), (f"shard{shard}", "recv")):
            numbers = [
                int(row[side].split(":")[1])
                for row in trace.actors.get(actor, [])
                if side in row and row[side].startswith(f"lane{shard}:")
            ]
            if numbers != list(range(1, len(numbers) + 1)):
                raise Malformed(f"{actor}: lane {shard} messages numbered {numbers}")
            if side == "send" and len(numbers) > trace.family.scope["max_sent"]:
                raise Malformed(f"lane {shard}: {len(numbers)} messages, beyond the scope")


def _shard_stop_record(row: dict, sends: dict[str, tuple[str, int]]) -> str:
    obs = row["obs"]

    def flag(key: str) -> int:
        return int(obs[key]) if key in obs else -1

    debts = -1
    if "debts" in obs:
        debts = sum(
            int(not amount) if debt.endswith("_empty") else amount
            for debt, amount in obs["debts"].items()
        )
    fields = {
        "label": row["action"],
        "byShard": row["actor"].startswith("shard"),
        "ord": row["ord"],
        "shard": row.get("shard", 0),
        "kind": row.get("kind", ""),
        "after": {sends[row["recv"]]} if "recv" in row else set(),
        "inflight": obs.get("inflight", -1),
        "stopping": flag("stopping"),
        "stop": flag("stop"),
        "exitPath": obs.get("exit_path", ""),
        "debts": debts,
        "exit": obs.get("exit", ""),
        "leftRunning": flag("left_running"),
        "joined": set(obs.get("joined", [])),
        "closed": {tuple(item) for item in obs.get("closed", [])},
        "result": obs.get("result", ""),
        "outcome": obs.get("outcome", ""),
        "journalled": flag("stopped_journalled"),
    }
    return "[" + ", ".join(f"{key} |-> {_tla(value)}" for key, value in fields.items()) + "]"


def _shard_stop_data(trace: Trace, coverage: bool) -> str:
    sends = {
        row["send"]: (actor, index)
        for actor, rows in trace.actors.items()
        for index, row in enumerate(rows, 1)
        if "send" in row
    }
    coord = trace.actors["coord"]
    outcome = coord[-1]["obs"]["outcome"]
    # The joined shards as the join phase observed them, not the join labels.
    joined = next(set(r["obs"]["joined"]) for r in coord if r["action"] == "CoordJoinsDone")
    return (
        _recs(trace, lambda row: _shard_stop_record(row, sends))
        + f"TOutcome == {_tla(outcome)}\n"
        f"TJoined == {_tla(joined)}\n"
        + _coverage(trace, coverage)
    )


def _shard_stop_constants(trace: Trace) -> str:
    scope = trace.family.scope
    return (
        f"    Shards = {_tla(set(scope['shards']))}\n"
        f"    LaneCap = {scope['lane_cap']}\n"
        f"    MaxSent = {scope['max_sent']}\n"
        "    AllowPanic = FALSE\n"
        '    Mutation = "None"\n'
    )


_SHARD_OBS = "inflight stopping"

# The actions an accepted shard-stop trace must show, "ReDrain" being a
# message received in the pass where the shard, after an Empty, loaded its
# stop as true.
_SHARD_STOP_MANDATORY = frozenset(
    {
        "CoordSend",
        "CoordRequestStop",
        "ShardObserveEmpty",
        "ShardCheckStop",
        "ShardRecvMsg",
        "ReDrain",
        "ShardObserveStopDirect",
        "ShardConfirmEmptyAfterStop",
        "ShardExitOk",
        "CoordJoin",
        "CoordJoinsDone",
        "WriterRequestStop",
        "CloseLane",
        "WriterAcceptStop",
        "WriterConsumeStop",
        "WriterJoin",
        "CoordReport",
    }
)

SHARD_STOP = Family(
    directory=MODELS / "shard-stop",
    model="MShardStop",
    trace_module="MShardStopTrace",
    # Every value of the header's scope but the planted defect.
    scope={
        "shards": [1, 2],
        "lane_cap": 4096,
        "max_sent": 2,
        "replay": "r2-shard-stop-trace",
        "from": "both shards registered, the coordinator listening",
        "to": "finish_threaded decided the outcome",
        "order": "one thread: emission order",
    },
    variants=tuple(
        {"planted": planted} for planted in ("none", "skip-redrain", "stopped-write-fails")
    ),
    labels={
        "CoordSend": _label("coord", shard=True, send="lane"),
        "CoordRequestStop": _label("coord", "stop", shard=True),
        "StopLoadEntry": _label("shard", _SHARD_OBS + " stop", shard=True),
        "LaneEmpty": _label("shard", _SHARD_OBS, shard=True),
        "StopLoad": _label("shard", _SHARD_OBS + " stop", shard=True),
        "LaneRecv": _label("shard", _SHARD_OBS, shard=True, recv="lane"),
        "ShardStopping": _label("shard", _SHARD_OBS, shard=True),
        "ShardExitOk": _label(
            "shard", _SHARD_OBS + " exit_path cancel_flag debts", shard=True, send="exit"
        ),
        "CoordJoin": _label("coord", "exit", shard=True, recv="exit"),
        "CoordJoinsDone": _label("coord", "left_running joined"),
        "WriterRequestStop": _label("coord", "closed"),
        "CloseLane": _label("coord", "closed", shard=True, kind=True),
        "WriterAcceptStop": _label("coord", "closed", send="writer-stop"),
        "WriterConsumeStop": _label("writer", recv="writer-stop", send="writer-stopped"),
        "StoppedRead": _label("coord", recv="writer-stopped"),
        "WriterJoin": _label("coord", "result"),
        "CoordReport": _label("coord", "outcome stopped_journalled result"),
    },
    unsupported={
        "CoordWriterIncomplete": "its outcome (writer_deadline) is not checked yet",
        "LaneDisconnected": "MShardStop has no disconnected lane",
    },
    terminal="CoordReport",
    terminal_actor="coord",
    mandatory=lambda _scope: _SHARD_STOP_MANDATORY,
    invariants=(
        "TypeOK",
        "StopNeverLost",
        "CleanExitDrainedAll",
        "PanicAlwaysReported",
        "WriterStopsAfterJoins",
        "NoSubmitAfterStopAccepted",
        "CleanOnlyWhenAllJoined",
        "LanesClosedBeforeStopAccepted",
    ),
    check_obs=_shard_stop_obs,
    check_trace=_shard_stop_trace,
    data=_shard_stop_data,
    constants=_shard_stop_constants,
    debts=frozenset(
        {
            "work_reads",
            "control_inputs",
            "outbox_empty",
            "retained_output_empty",
            "pending_inline",
            "pending_qos0",
        }
    ),
    diagnostic=frozenset({"cancel_flag"}),
)


# The family session-open-batch.

_RECEIPTS = ("none", "committed", "refused", "fenced")
_REPLIES = ("committed", "refused", "unknown")
_OUTCOMES = ("committed", "refused", "fenced", "unknown")
# Model operations: MSessionOpenBatch's Ops.
_MAX_OPS = 6


def _identity(where: str, value) -> str:
    if not isinstance(value, str) or not value:
        raise Malformed(f"{where}: not an identity: {value!r}")
    return value


# Canonical decimal integers: no sign, no leading zero, at most u64.
_CANONICAL = r"(?:0|[1-9][0-9]{0,19})"
_POSITIVE = r"[1-9][0-9]{0,19}"
_OPERATION = re.compile(rf"({_POSITIVE}):({_CANONICAL}):({_POSITIVE}):({_POSITIVE})")
_U64 = 2**64 - 1


def _operation(where: str, value) -> str:
    """``<incarnation>:<owner>:<epoch>:<sequence>``, each a canonical
    integer of at most 64 bits, the incarnation numbered on the recording
    thread: one operation has one spelling."""
    found = _OPERATION.fullmatch(value) if isinstance(value, str) else None
    if not found or any(int(part) > _U64 for part in found.groups()):
        raise Malformed(f"{where}: not an operation: {value!r}")
    return value


def _bindings(where: str, value) -> list:
    """Sessions bound to clients: ``[client, session, opening operation or
    "none"]``, each client and each session once."""
    if not isinstance(value, list) or any(
        not isinstance(item, list) or len(item) != 3 for item in value
    ):
        raise Malformed(f"{where}: not a list of bindings: {value!r}")
    for client, session, opener in value:
        _identity(where, client)
        if (
            not isinstance(session, str)
            or not re.fullmatch(_POSITIVE, session)
            or int(session) > _U64
        ):
            raise Malformed(f"{where}: not a session id: {session!r}")
        if opener != "none":
            _operation(where, opener)
    for column in (0, 1):
        named = [item[column] for item in value]
        if len(set(named)) != len(named):
            raise Malformed(f"{where}: bound twice: {value!r}")
    return value


def _sob_obs(family: Family, where: str, action: str, obs: dict) -> None:
    for key, value in obs.items():
        here = f"{where}: {action}.{key}"
        if key == "op":
            _operation(here, value)
        elif key == "client":
            _identity(here, value)
        elif key in ("creates", "member", "close_followup", "live", "pending"):
            _bool(here, value)
        elif key in ("sessions", "capacity", "incarnation", "epoch"):
            _count(here, value)
        elif key == "members":
            if not isinstance(value, list) or not value:
                raise Malformed(f"{here}: {value!r}")
            for item in value:
                _operation(here, item)
            if len(set(value)) != len(value):
                raise Malformed(f"{here}: an operation named twice: {value!r}")
        elif key in ("store", "owner"):
            _bindings(here, value)
        elif key == "receipts":
            if not isinstance(value, list) or any(item not in _RECEIPTS for item in value):
                raise Malformed(f"{here}: {value!r}")
        elif key in ("before", "after", "receipt"):
            if value not in _RECEIPTS:
                raise Malformed(f"{here}: {value!r}")
        elif key == "reply":
            if value not in _REPLIES:
                raise Malformed(f"{here}: {value!r}")
        elif key == "outcome":
            if value not in _OUTCOMES:
                raise Malformed(f"{here}: {value!r}")
        else:
            raise Malformed(f"{here}: unknown observation")
    if action == "GroupCommit" and len(obs["receipts"]) != len(obs["members"]):
        raise Malformed(f"{where}: {len(obs['receipts'])} receipts for {obs['members']}")


def _sob_operations(obs: dict) -> list[str]:
    """Every operation a record names, its own, a group's, and the openers
    of the sessions it saw."""
    named = [obs["op"]] if "op" in obs else []
    named += obs.get("members", [])
    for binding in obs.get("store", []) + obs.get("owner", []):
        if binding[2] != "none":
            named.append(binding[2])
    return named


def _sob_numbering(trace: Trace) -> tuple[dict[str, int], dict[str, int], dict[str, int]]:
    """Operations and sessions numbered in order of first appearance,
    clients in the scope's order (each recorded client was checked to be
    one of them)."""
    ops: dict[str, int] = {}
    clients = {client: number for number, client in enumerate(trace.scope["clients"], 1)}
    sessions: dict[str, int] = {}
    rows = sorted((row for rows in trace.actors.values() for row in rows), key=lambda r: r["ord"])
    for row in rows:
        obs = row["obs"]
        for op in _sob_operations(obs):
            ops.setdefault(op, len(ops) + 1)
        for binding in obs.get("store", []) + obs.get("owner", []):
            sessions.setdefault(binding[1], len(sessions) + 1)
    return ops, clients, sessions


def _sob_trace(trace: Trace) -> None:
    # Every operation is one of the run: of the store's incarnation and its
    # last opened epoch, which the store reported, and of the scope's owner;
    # every client one of the scope's. Checked before anything is numbered.
    settled = trace.actors[trace.family.terminal_actor][-1]["obs"]
    run = (settled["incarnation"], trace.scope["owner"], settled["epoch"])
    for rows in trace.actors.values():
        for row in rows:
            obs = row["obs"]
            for op in _sob_operations(obs):
                incarnation, owner, epoch, _ = (int(part) for part in op.split(":"))
                if incarnation != run[0]:
                    raise Malformed(
                        f"{row['action']}: operation {op} of another store incarnation "
                        f"than the run's ({run[0]})"
                    )
                if (owner, epoch) != run[1:]:
                    raise Malformed(
                        f"{row['action']}: operation {op} of another owner or epoch than "
                        f"the run's ({run[1]}, {run[2]})"
                    )
            named = [obs["client"]] if "client" in obs else []
            named += [binding[0] for binding in obs.get("store", []) + obs.get("owner", [])]
            for client in named:
                if client not in trace.scope["clients"]:
                    raise Malformed(
                        f"{row['action']}: client {client!r} beyond the scope's "
                        f"{trace.scope['clients']}"
                    )
    ops, _, _ = _sob_numbering(trace)
    if len(ops) > _MAX_OPS:
        raise Malformed(f"{len(ops)} operations, beyond the model's")


def _sob_record(
    row: dict, ops: dict[str, int], clients: dict[str, int], sessions: dict[str, int]
) -> str:
    obs = row["obs"]

    def flag(key: str) -> int:
        return int(obs[key]) if key in obs else -1

    def bound(key: str) -> set:
        return {
            (clients[client], sessions[session], 0 if opener == "none" else ops[opener])
            for client, session, opener in obs.get(key, [])
        }

    fields = {
        "label": row["action"],
        "ord": row["ord"],
        "op": ops[obs["op"]] if "op" in obs else -1,
        "client": clients[obs["client"]] if "client" in obs else -1,
        "creates": flag("creates"),
        "member": flag("member"),
        "sessions": obs.get("sessions", -1),
        "capacity": obs.get("capacity", -1),
        "followup": flag("close_followup"),
        "members": tuple(ops[op] for op in obs.get("members", [])),
        "receipts": tuple(obs.get("receipts", [])),
        "store": bound("store"),
        "reply": obs.get("reply", ""),
        "live": flag("live"),
        "before": obs.get("before", ""),
        "outcome": obs.get("outcome", ""),
        "after": obs.get("after", ""),
        "receipt": obs.get("receipt", ""),
        "owner": bound("owner"),
        "pending": flag("pending"),
    }
    return "[" + ", ".join(f"{key} |-> {_tla(value)}" for key, value in fields.items()) + "]"


def _sob_data(trace: Trace, coverage: bool) -> str:
    ops, clients, sessions = _sob_numbering(trace)
    return (
        _recs(trace, lambda row: _sob_record(row, ops, clients, sessions))
        + f"FaultClient == {clients[trace.scope['fault_client']]}\n"
        + _coverage(trace, coverage)
    )


def _sob_constants(trace: Trace) -> str:
    scope = trace.scope
    return (
        f"    MaxClients = {len(scope['clients'])}\n"
        f"    Capacity = {scope['capacity']}\n"
        f"    MaxConcurrent = {scope['max_concurrent']}\n"
        "    Faults = TRUE\n"
        '    Mutation = "none"\n'
    )


# What a trace of each run must witness: R1, a group of two committed
# with one answer lost, resolved from its receipt; the control, an open
# withheld from its group, fenced and refused.
_SOB_MANDATORY = {
    "lose-answer": frozenset(
        {
            "SubmitBatchOpen",
            "GroupCommitBatch",
            "BatchOfTwo",
            "CommitUnanswered",
            "TimeoutAndResolve",
            "ResolveFromReceipt",
            "ApplyCommitted",
        }
    ),
    "withhold": frozenset(
        {
            "SubmitBatchOpen",
            "GroupCommitBatch",
            "TimeoutAndResolve",
            "ResolveFence",
            "ApplyCommitted",
            "ApplyRefused",
        }
    ),
}

SESSION_OPEN_BATCH = Family(
    directory=MODELS / "session-open-batch",
    model="MSessionOpenBatch",
    trace_module="MSessionOpenBatchTrace",
    scope={
        "clients": ["r1-a", "r1-b"],
        "owner": 0,
        "capacity": 4096,
        "max_concurrent": 32,
        "store": "sqlite",
        "fault_client": "r1-a",
        "from": "the coordinator listening, the store fresh",
        "to": "no open left undecided",
        "order": "one thread: emission order",
    },
    variants=(
        {"replay": "r1-lost-open-answer", "fault": "lose-answer", "planted": "none"},
        {"replay": "r1-withheld-open", "fault": "withhold", "planted": "none"},
        {
            "replay": "r1-lost-open-answer",
            "fault": "lose-answer",
            "planted": "undecided-as-refused",
        },
    ),
    labels={
        "SubmitOpen": _label(
            "coord", "op client creates member sessions capacity close_followup"
        ),
        "ResolveAsk": _label("coord", "op"),
        "GroupCommit": _label("writer", "members receipts store"),
        "Resolve": _label("writer", "op before outcome after store"),
        "OwnerResult": _label("coord", "op reply live sessions"),
        "Withheld": _label("writer", "op receipt"),
        "Answer": _label("writer", "op reply"),
        "Settled": _label("coord", "owner sessions pending store incarnation epoch"),
        "GroupTaken": _label("writer", "members"),
    },
    unsupported={
        "SubmitOther": "a lifecycle command other than a session open is not in the scope",
        "GroupCommitOther": "a commit of another command, or not one transaction, "
        "is not in the scope",
        "GroupTakenOther": "a group of another command than session opens is not in the scope",
    },
    terminal="Settled",
    terminal_actor="coord",
    mandatory=lambda scope: _SOB_MANDATORY[scope["fault"]],
    invariants=(
        "TypeOK",
        "CapacityRespected",
        "AtMostOneFlightPerClient",
        "NoExclusiveOverlap",
        "OwnerStoreConsistentWhenIdle",
        "NoUnexpectedBatchRefusal",
        "KnowledgeMatchesDecision",
    ),
    check_obs=_sob_obs,
    check_trace=_sob_trace,
    data=_sob_data,
    constants=_sob_constants,
)

FAMILIES = {"shard-stop": SHARD_STOP, "session-open-batch": SESSION_OPEN_BATCH}


def parse(text: str) -> Trace:
    """Read a trace and run every check made before TLC."""
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    if not lines:
        raise Malformed("empty trace")
    rows = []
    for number, line in enumerate(lines, 1):
        try:
            row = json.loads(line)
        except ValueError as error:
            raise Malformed(f"line {number}: not JSON: {error}") from error
        if not isinstance(row, dict):
            raise Malformed(f"line {number}: not an object")
        rows.append(row)
    header, records = rows[0], rows[1:]
    if set(header) != {"schema", "family", "scope"}:
        raise Malformed(f"header: keys {sorted(header)}, not schema, family and scope")
    if header["schema"] != SCHEMA:
        raise Malformed(f"header: unknown schema {header['schema']!r}")
    family = FAMILIES.get(header["family"])
    if family is None:
        raise Malformed(f"header: unknown family {header['family']!r}")
    scope = header["scope"]
    keys = {*family.scope, *family.variants[0]}
    if not isinstance(scope, dict) or set(scope) != keys:
        raise Malformed(f"header: scope keys differ from {sorted(keys)}")
    for key, value in family.scope.items():
        if not _same(scope[key], value):
            raise Malformed(f"header: scope {key} is {scope[key]!r}, not {value!r}")
    if not any(
        all(_same(scope[key], value) for key, value in variant.items())
        for variant in family.variants
    ):
        varying = {key: scope[key] for key in family.variants[0]}
        raise Malformed(f"header: no run of the family, or an unknown planted defect: {varying}")
    if not records:
        raise Malformed("no record: the projection onto the model is empty")
    real = scope.get("order") == REAL_THREADS
    actors: dict[str, list[dict]] = {}
    for number, row in enumerate(records, 2):
        _check_record(family, f"line {number}", row, real)
        actors.setdefault(row["actor"], []).append(row)
    if real:
        trace = Trace(family, scope, actors)
        _real_threads(trace, records)
        family.check_trace(trace)
        return trace
    for actor, rows_of in actors.items():
        rows_of.sort(key=lambda row: row["seq"])
        seqs = [row["seq"] for row in rows_of]
        if seqs != list(range(len(rows_of))):
            raise Malformed(f"{actor}: sequence {seqs} is not 0, 1, 2, ...")
        ords = [row["ord"] for row in rows_of]
        if ords != sorted(set(ords)):
            raise Malformed(f"{actor}: emission ordinals {ords} do not follow its sequence")
    all_ords = sorted(row["ord"] for row in records)
    if all_ords != list(range(1, len(records) + 1)):
        raise Malformed("emission ordinals are not 1..N")
    trace = Trace(family, scope, actors)
    terminals = sum(row["action"] == family.terminal for row in records)
    if terminals > 1:
        raise Malformed(f"{terminals} records {family.terminal}: the run has one outcome")
    if max(records, key=lambda row: row["ord"])["action"] != family.terminal:
        raise Malformed("the last record is not the outcome: truncated")
    last = actors.get(family.terminal_actor)
    if not last or last[-1]["action"] != family.terminal:
        raise Malformed(f"the {family.terminal_actor}'s last record is not the outcome: truncated")
    _check_causes(trace)
    family.check_trace(trace)
    return trace


def _check_record(family: Family, where: str, row: dict, real: bool = False) -> None:
    action = row.get("action")
    if action in family.unsupported:
        raise Malformed(f"{where}: {action} is unsupported: {family.unsupported[action]}")
    label = family.labels.get(action) if isinstance(action, str) else None
    if label is None:
        raise Malformed(f"{where}: no model action for label {action!r}")
    expected = set(RECORD_KEYS | (REAL_KEYS if real else frozenset()))
    for key, present in (
        ("shard", label.shard),
        ("kind", label.kind),
        ("send", label.send),
        ("recv", label.recv),
    ):
        if present and (key not in label.optional or key in row):
            expected.add(key)
    if set(row) != expected:
        raise Malformed(f"{where}: {action} has keys {sorted(row)}, not {sorted(expected)}")
    actor = row["actor"]
    if real:
        if row["thread"] != actor or not isinstance(actor, str):
            raise Malformed(f"{where}: {action} of {actor!r} on thread {row['thread']!r}")
        sync = row["sync"]
        if not isinstance(sync, list):
            raise Malformed(f"{where}: sync {sync!r}")
        locks = []
        for section in sync:
            found = _SECTION.fullmatch(section) if isinstance(section, str) else None
            if not found or found.group(1) not in label.sync:
                raise Malformed(f"{where}: {action} in section {section!r}")
            locks.append(found.group(1))
        if len(set(locks)) != len(locks):
            raise Malformed(f"{where}: {action} in two sections of one lock: {sync!r}")
    if label.actor == "shard":
        found = re.fullmatch(r"shard([1-9][0-9]*)", str(actor))
        if not found or int(found.group(1)) != row["shard"]:
            raise Malformed(f"{where}: {action} of actor {actor!r} for shard {row['shard']!r}")
    elif isinstance(label.actor, re.Pattern):
        if not isinstance(actor, str) or not label.actor.fullmatch(actor):
            raise Malformed(f"{where}: {action} is not a record of {actor!r}")
    elif actor != label.actor:
        raise Malformed(f"{where}: {action} is a record of {label.actor}, not {actor!r}")
    _count(f"{where}: seq", row["seq"])
    _count(f"{where}: ord", row["ord"])
    if label.shard and (
        type(row["shard"]) is not int or row["shard"] not in family.scope["shards"]
    ):
        raise Malformed(f"{where}: shard {row['shard']!r} outside the scope")
    if label.kind and row["kind"] not in ("request", "control"):
        raise Malformed(f"{where}: lane kind {row['kind']!r}")
    obs = row["obs"]
    if not isinstance(obs, dict) or set(obs) != label.obs:
        raise Malformed(f"{where}: {action} observes {sorted(obs)}, not {sorted(label.obs)}")
    family.check_obs(family, where, action, obs)
    for side in ("send", "recv"):
        expected_cause = getattr(label, side)
        if expected_cause is None or side not in row:
            continue
        cause = row[side]
        if isinstance(expected_cause, re.Pattern):
            pattern = expected_cause.pattern
        elif expected_cause == "lane":
            pattern = rf"lane{row['shard']}:[1-9][0-9]*"
        elif expected_cause == "exit":
            pattern = rf"exit{row['shard']}"
        else:
            pattern = re.escape(expected_cause)
        if not isinstance(cause, str) or not re.fullmatch(pattern, cause):
            raise Malformed(f"{where}: {action} {side} {cause!r}")


def _real_threads(trace: Trace, records: list[dict]) -> None:
    """The checks of a run on real threads: each thread one actor, its
    records numbered on it; every cause received sent once by another
    thread; every lock's sections numbered 1..N, each on one thread and
    consecutive there; the order the threads and these edges give acyclic.
    No order between threads is read from anything else."""
    family = trace.family
    for actor, rows_of in trace.actors.items():
        rows_of.sort(key=lambda row: row["seq"])
        seqs = [row["seq"] for row in rows_of]
        if seqs != list(range(len(rows_of))):
            raise Malformed(f"{actor}: sequence {seqs} is not 0, 1, 2, ...")
        ords = [row["ord"] for row in rows_of]
        if ords != list(range(1, len(rows_of) + 1)):
            raise Malformed(f"{actor}: ordinals {ords} on its thread are not 1..n in its sequence")
    terminals = sum(row["action"] == family.terminal for row in records)
    if terminals != 1:
        raise Malformed(f"{terminals} records {family.terminal}: the run has one outcome")
    last = trace.actors.get(family.terminal_actor)
    if not last or last[-1]["action"] != family.terminal:
        raise Malformed(f"the {family.terminal_actor}'s last record is not the outcome: truncated")
    after: dict[tuple[str, int], set[tuple[str, int]]] = {
        (actor, index): set()
        for actor, rows_of in trace.actors.items()
        for index in range(1, len(rows_of) + 1)
    }
    sends: dict[str, tuple[str, int]] = {}
    sections: dict[str, dict[int, list[tuple[str, int]]]] = {}
    for actor, rows_of in trace.actors.items():
        for index, row in enumerate(rows_of, 1):
            if "send" in row:
                if row["send"] in sends:
                    raise Malformed(f"{actor}: {row['send']} sent twice")
                sends[row["send"]] = (actor, index)
            for section in row["sync"]:
                lock, number = section.split(":")
                sections.setdefault(lock, {}).setdefault(int(number), []).append((actor, index))
    received: set[str] = set()
    own: list[tuple[tuple[str, int], tuple[str, int]]] = []
    for actor, rows_of in trace.actors.items():
        for index, row in enumerate(rows_of, 1):
            if "recv" not in row:
                continue
            cause = row["recv"]
            if cause not in sends or sends[cause][0] == actor:
                raise Malformed(f"{actor}: receives {cause}, which no other thread sent")
            if cause in received:
                raise Malformed(f"{actor}: {cause} received twice")
            received.add(cause)
            after[(actor, index)].add(sends[cause])
    for lock, numbered in sections.items():
        if sorted(numbered) != list(range(1, len(numbered) + 1)):
            raise Malformed(f"lock {lock}: sections {sorted(numbered)}, an edge is missing")
        for number, members in numbered.items():
            threads = {actor for actor, _ in members}
            indices = sorted(index for _, index in members)
            if len(threads) != 1 or indices != list(range(indices[0], indices[-1] + 1)):
                raise Malformed(f"lock {lock}: section {number} is not one run of one thread")
            if number > 1:
                previous = max(numbered[number - 1], key=lambda member: member[1])
                first = min(members, key=lambda member: member[1])
                if previous[0] != members[0][0]:
                    after[first].add(previous)
                else:
                    # Two sections of one thread: its own order must agree.
                    own.append((first, previous))
    # Acyclic: each thread's order and the edges.
    pending = {node: set(edges) for node, edges in after.items()}
    for actor, index in after:
        if index > 1:
            pending[(actor, index)].add((actor, index - 1))
    for node, previous in own:
        pending[node].add(previous)
    done: set[tuple[str, int]] = set()
    while True:
        ready = [node for node, edges in pending.items() if edges <= done]
        if not ready:
            break
        for node in ready:
            done.add(node)
            del pending[node]
    if pending:
        raise Malformed(f"a cycle through {sorted(pending)[:4]}: the edges order no run")
    trace.after = after


def _check_causes(trace: Trace) -> None:
    sends: dict[str, dict] = {}
    for actor, rows in trace.actors.items():
        for row in rows:
            if "send" in row:
                if row["send"] in sends:
                    raise Malformed(f"{actor}: {row['send']} sent twice")
                sends[row["send"]] = row
    received: set[str] = set()
    for actor, rows in trace.actors.items():
        for row in rows:
            if "recv" not in row:
                continue
            cause = row["recv"]
            if cause not in sends or sends[cause]["actor"] == actor:
                raise Malformed(f"{actor}: receives {cause}, which no other actor sent")
            if cause in received:
                raise Malformed(f"{actor}: {cause} received twice")
            if sends[cause]["ord"] > row["ord"]:
                raise Malformed(f"{actor}: receives {cause} before it was sent")
            received.add(cause)


def _tla(value) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, (set, frozenset)):
        return "{" + ", ".join(sorted(_tla(item) for item in value)) + "}"
    if isinstance(value, tuple):
        return "<<" + ", ".join(_tla(item) for item in value) + ">>"
    raise TypeError(value)


def _recs(trace: Trace, render: Callable[[dict], str]) -> str:
    """Actors, Recs (each actor's records, rendered) and Total."""
    cases = "\n      [] ".join(
        f"a = {_tla(actor)} -> <<\n          "
        + ",\n          ".join(render(row) for row in rows)
        + ">>"
        for actor, rows in sorted(trace.actors.items())
    )
    total = sum(len(rows) for rows in trace.actors.values())
    return (
        f"Actors == {_tla(set(trace.actors))}\n"
        f"Recs == [a \\in Actors |->\n    CASE {cases}]\n"
        f"Total == {total}\n"
    )


def _coverage(trace: Trace, coverage: bool) -> str:
    mandatory = trace.family.mandatory(trace.scope)
    return f"Mandatory == {_tla(set(mandatory))}\nCoverage == {_tla(coverage)}\n"


def data_module(trace: Trace, coverage: bool) -> str:
    """The generated data module of the family's trace specification: the
    trace as TLA+ values."""
    name = f"{trace.family.trace_module}Data"
    return (
        f"{'-' * 10} MODULE {name} {'-' * 10}\n"
        "\\* Generated by models/check_trace.py from a recorded trace.\n"
        "EXTENDS Integers\n"
        + trace.family.data(trace, coverage)
        + f"{'=' * 40}\n"
    )


def config(trace: Trace) -> str:
    invariants = "\n    ".join((*trace.family.invariants, ACCEPTANCE))
    return (
        "SPECIFICATION TraceSpec\n"
        "CONSTANTS\n"
        + trace.family.constants(trace)
        + f"INVARIANTS\n    {invariants}\n"
        "CHECK_DEADLOCK FALSE\n"
    )


def run_tlc_process(java: str, jar: Path, directory: Path, module: str) -> TlcRun:
    """Run TLC once on ``module`` in ``directory``."""
    # TLC writes its standard modules into java.io.tmpdir before it parses
    # them: a run of its own, not the shared /tmp, so that another TLC
    # process cannot rewrite them under it.
    (directory / "tmp").mkdir(exist_ok=True)
    command = [
        java,
        "-XX:+UseParallelGC",
        f"-Djava.io.tmpdir={directory / 'tmp'}",
        "-cp",
        str(jar),
        "tlc2.TLC",
        "-workers",
        "1",
        "-metadir",
        str(directory / "meta"),
        "-config",
        f"{module}.cfg",
        f"{module}.tla",
    ]
    try:
        done = subprocess.run(  # nosec B603 - fixed argv, no shell
            command,
            cwd=directory,
            capture_output=True,
            text=True,
            check=False,
            timeout=TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired as expired:
        output = expired.output if isinstance(expired.output, str) else ""
        return TlcRun(None, output, timed_out=True)
    return TlcRun(done.returncode, done.stdout + done.stderr)


_INVARIANT = re.compile(r"^Error: Invariant (\w+) is violated\.$", re.MULTILINE)
_STATES = re.compile(r"^(\d+) states generated, (\d+) distinct states found", re.MULTILINE)
_FINISHED = re.compile(r"^Finished in .*$", re.MULTILINE)
_PASSED = "Model checking completed. No error has been found."
# TLC's exit statuses (tlc2.output.EC.ExitStatus): 0 no error, 12 a safety
# violation.
_EXIT_PASSED, _EXIT_VIOLATION = 0, 12


def classify(run: TlcRun) -> tuple[str, str]:
    """``("accepted" | "refused" | "inconclusive", account)`` of one run;
    only a run that exited by itself, with TLC's final account and the exit
    status of its report, concludes anything."""
    if run.timed_out or run.returncode is None:
        return "inconclusive", "TLC timed out"
    output = run.output
    states = _STATES.search(output)
    if not states or not _FINISHED.search(output):
        return "inconclusive", f"TLC's output has no final account (exit {run.returncode})"
    account = f"{states.group(2)} distinct states"
    violated = _INVARIANT.findall(output)
    if run.returncode == _EXIT_VIOLATION and len(violated) == 1:
        if violated[0] == ACCEPTANCE:
            return "accepted", account
        return "refused", f"{violated[0]} violated, {account}"
    if run.returncode == _EXIT_PASSED and not violated and _PASSED in output:
        return "refused", f"no execution reaches the end of the trace, {account}"
    return "inconclusive", f"TLC exited {run.returncode}:\n{output[-2000:]}"


def model_check(trace: Trace) -> Verdict:
    """TLC on the trace without coverage, then with it."""
    java = shutil.which("java")
    if java is None:
        return Verdict("inconclusive", "java is required to run TLC: nothing was checked")
    family = trace.family
    module = family.trace_module
    accounts = []
    for coverage in (False, True):
        with tempfile.TemporaryDirectory(prefix="mqttiumd-trace-") as work:
            directory = Path(work)
            shutil.copy(family.directory / f"{family.model}.tla", directory)
            shutil.copy(family.directory / "trace" / f"{module}.tla", directory)
            (directory / f"{module}Data.tla").write_text(data_module(trace, coverage))
            (directory / f"{module}.cfg").write_text(config(trace))
            run = run_tlc_process(java, run_tlc.tla2tools_jar(), directory, module)
        result, account = classify(run)
        accounts.append(account)
        if result == "inconclusive":
            return Verdict("inconclusive", account)
        if result == "refused":
            kind = "coverage-refused" if coverage else "model-refused"
            return Verdict(kind, account)
    return Verdict("accepted", f"accepted by TLC ({'; '.join(accounts)})")


def judge(text: str) -> Verdict:
    try:
        trace = parse(text)
    except Malformed as malformed:
        return Verdict("malformed", str(malformed))
    return model_check(trace)


def judge_file(path: Path) -> Verdict:
    return judge(path.read_text(encoding="utf-8"))


@dataclass(frozen=True)
class Fixture:
    """What a kept trace must be: its family, the values of its header's
    scope that name its run (the planted defect among them), and its
    verdict."""

    family: str
    run: dict
    verdict: str
    # A run on real threads is not the same text each time: its fresh
    # recording is judged, and the kept one is not compared with it.
    stable: bool = True
    # A refused fixture's verdict is credited only if this says why the
    # model refused it: given the trace, None, or what is wrong.
    credit: Callable[[str], str | None] | None = None


TRACE_DIR = SHARD_STOP.directory / "trace"
_R2 = "r2-shard-stop-trace"
RECORDED = {
    "r2.ndjson": Fixture("shard-stop", {"replay": _R2, "planted": "none"}, "accepted"),
    "r2-skip-redrain.ndjson": Fixture(
        "shard-stop", {"replay": _R2, "planted": "skip-redrain"}, "model-refused"
    ),
    "r2-stopped-fails.ndjson": Fixture(
        "shard-stop", {"replay": _R2, "planted": "stopped-write-fails"}, "model-refused"
    ),
}
SOB_TRACE_DIR = SESSION_OPEN_BATCH.directory / "trace"
_LOST = {"replay": "r1-lost-open-answer", "fault": "lose-answer"}
SOB_RECORDED = {
    "r1.ndjson": Fixture("session-open-batch", {**_LOST, "planted": "none"}, "accepted"),
    "r1-control.ndjson": Fixture(
        "session-open-batch",
        {"replay": "r1-withheld-open", "fault": "withhold", "planted": "none"},
        "accepted",
    ),
    "r1-undecided-as-refused.ndjson": Fixture(
        "session-open-batch", {**_LOST, "planted": "undecided-as-refused"}, "model-refused"
    ),
}
# Every family's kept traces, and the replay tests that record them.
ALL_RECORDED = ((TRACE_DIR, RECORDED), (SOB_TRACE_DIR, SOB_RECORDED))
RECORDING_TESTS = ("r2_records", "r1_records")

# Families kept in their own modules: each registers its family, its kept
# traces and the tests that record them.
sys.path.insert(0, str(MODELS))
for _module in (
    "trace_reactor_wake",
    "trace_group_commit",
    "trace_disconnect_queue",
    "trace_transport_credit",
    "trace_inline_lease",
    "trace_shard_detach",
    "trace_takeover",
    "trace_policy_reload",
):
    _imported = importlib.import_module(_module)
    _family, _kept, _recorded, _tests = _imported.register(sys.modules[__name__])
    # A module names its family when that is not its model's directory.
    FAMILIES[getattr(_imported, "NAME", _family.directory.name)] = _family
    ALL_RECORDED += ((_kept, _recorded),)
    RECORDING_TESTS += _tests


def judge_recorded(
    fresh: Path,
    kept: Path,
    update: bool,
    recorded: dict[str, Fixture] | None = None,
) -> int:
    """Judge the traces recorded in ``fresh``; compare them with ``kept``,
    or, with ``update``, replace those once every fixture got its verdict."""
    return judge_all_recorded(fresh, ((kept, RECORDED if recorded is None else recorded),), update)


def _run_of(text: str, fixture: Fixture) -> tuple[str | None, dict]:
    """The family and the run a trace's header names, read as the fixture
    names them."""
    try:
        header = json.loads(text.split("\n", 1)[0])
        scope = header["scope"]
        return header["family"], {key: scope.get(key) for key in fixture.run}
    except (ValueError, KeyError, TypeError, AttributeError):
        return None, {}


def judge_all_recorded(
    fresh: Path, sets: tuple[tuple[Path, dict[str, Fixture]], ...], update: bool
) -> int:
    """``judge_recorded`` for several kept directories: nothing is compared
    or replaced before every fixture of every one is of its family and run
    and got its verdict."""
    failures = 0
    for _kept, recorded in sets:
        for name, fixture in recorded.items():
            path = fresh / name
            if not path.is_file():
                print(f"FAIL {name}: not recorded", file=sys.stderr)
                failures += 1
                continue
            failures += not judge_fixture(path, name, fixture)
    if failures:
        return 1
    for kept, recorded in sets:
        for name, fixture in recorded.items():
            if update:
                shutil.copy(fresh / name, kept / name)
            elif not (kept / name).is_file() or (
                fixture.stable and (kept / name).read_bytes() != (fresh / name).read_bytes()
            ):
                print(f"FAIL {name}: differs from the kept trace", file=sys.stderr)
                failures += 1
    return 1 if failures else 0


def judge_fixture(path: Path, label: str, fixture: Fixture) -> bool:
    """Whether the trace at ``path`` is of its fixture's family and run and
    gets its verdict, credited; one line says so."""
    text = path.read_text(encoding="utf-8")
    family, run = _run_of(text, fixture)
    verdict = judge(text)
    ok = (
        verdict.kind == fixture.verdict
        and family == fixture.family
        and all(_same(run.get(key), value) for key, value in fixture.run.items())
    )
    if ok and fixture.credit is not None:
        why = fixture.credit(text)
        if why is not None:
            ok = False
            verdict = Verdict(verdict.kind, f"{verdict.account}; not credited: {why}")
    print(
        f"{'ok  ' if ok else 'FAIL'} {label} ({family} {run}): "
        f"{verdict.kind}, expected {fixture.verdict}: {verdict.account}"
    )
    return ok


def kept_traces() -> list[tuple[Path, Fixture]]:
    """Every kept trace with what it must be: the one list, ``ALL_RECORDED``,
    that ``--record`` also compares with."""
    return [
        (kept / name, fixture)
        for kept, recorded in ALL_RECORDED
        for name, fixture in recorded.items()
    ]


def judge_kept(root: Path = MODELS, listing: bool = False) -> int:
    """Judge every kept trace against its fixture; a trace file under a
    ``trace/`` directory that no family keeps, and a kept trace that is
    missing, fail too."""
    kept = kept_traces()
    failures = 0
    named = {path.resolve() for path, _ in kept}
    for stray in sorted(root.glob("*/trace/*.ndjson")):
        if stray.resolve() not in named:
            print(f"FAIL {stray.relative_to(root)}: kept by no trace family", file=sys.stderr)
            failures += 1
    for path, fixture in kept:
        label = str(path.relative_to(root)) if path.is_relative_to(root) else str(path)
        if listing:
            print(f"{fixture.verdict:<14} {label}")
        elif not path.is_file():
            print(f"FAIL {label}: kept by {fixture.family}, does not exist", file=sys.stderr)
            failures += 1
        else:
            failures += not judge_fixture(path, label, fixture)
    return 1 if failures else 0


# The recording run, its build included, ends within this many seconds;
# each recording test has its own deadline too.
RECORDING_DEADLINE = 3 * 3600


def record(update: bool) -> int:
    """Record R2, R1 and their planted defects again, judge them, compare."""
    with tempfile.TemporaryDirectory(prefix="mqttiumd-trace-record-") as out:
        env = dict(os.environ, MQTTIUMD_MODEL_TRACE_DIR=out)
        command = [
            "cargo",
            "test",
            "-p",
            "mqttiumd",
            "--lib",
            "--features",
            "model-trace,test-hooks",
            "--locked",
            "--",
            *RECORDING_TESTS,
            "--test-threads",
            "1",
        ]
        try:
            done = subprocess.run(  # nosec B603
                command, cwd=MQTTIUMD, env=env, check=False, timeout=RECORDING_DEADLINE
            )
        except subprocess.TimeoutExpired:
            print(
                f"the recording tests did not end within {RECORDING_DEADLINE} s", file=sys.stderr
            )
            return 1
        if done.returncode != 0:
            print("the recording tests failed", file=sys.stderr)
            return 1
        return judge_all_recorded(Path(out), ALL_RECORDED, update)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("traces", nargs="*", type=Path, help="NDJSON traces to check")
    parser.add_argument(
        "--expect",
        choices=[kind for kind in VERDICTS if kind != "inconclusive"],
        default="accepted",
        help="the verdict each trace must get (default: accepted)",
    )
    parser.add_argument(
        "--record", action="store_true", help="record R2 and R1 again and judge them"
    )
    parser.add_argument(
        "--update", action="store_true", help="with --record: keep the new traces"
    )
    parser.add_argument(
        "--kept",
        action="store_true",
        help="judge every kept trace against the verdict its family declares",
    )
    parser.add_argument(
        "--list", action="store_true", help="with --kept: print each kept trace and its verdict"
    )
    args = parser.parse_args(argv)
    if args.kept:
        if args.traces or args.record or args.expect != "accepted":
            parser.error("--kept takes no trace, --expect or --record")
        return judge_kept(listing=args.list)
    if args.list:
        parser.error("--list goes with --kept")
    if args.record:
        return record(args.update)
    if not args.traces:
        parser.error("no trace given")
    failures = 0
    for path in args.traces:
        verdict = judge_file(path)
        ok = verdict.kind == args.expect
        failures += not ok
        print(
            f"{'ok  ' if ok else 'FAIL'} {path}: {verdict.kind}, "
            f"expected {args.expect}: {verdict.account}"
        )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
