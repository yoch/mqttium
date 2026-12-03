"""Check a recorded runtime trace against its TLA+ model, fail-closed.

Run from ``mqttiumd/``::

    python models/check_trace.py models/shard-stop/trace/r2.ndjson
    python models/check_trace.py --expect model-refused \
      models/shard-stop/trace/r2-skip-redrain.ndjson
    python models/check_trace.py --record      # record R2 again, judge, compare

A trace (ADR 0072 §4) is NDJSON: a header ``{"schema": "mqttiumd-trace/v1",
"family", "scope"}``, then one record per step of an actor of the runtime,
built under the test-only feature ``model-trace`` (``src/model_trace.rs``).
One family is known, ``shard-stop`` (``models/shard-stop/README.md``,
"Trace check", is its design: scope, linearisation points, stutters,
observations). The recorded runs are deterministic replays on one thread:
each record carries its emission ordinal ``ord``, and the trace is followed
in that order.

A trace gets one of five verdicts:

``malformed``
    refused by this script before TLC: an unknown schema or family, a scope
    other than the family's (shards, bounds, replay, start, end, order, the
    planted defect), an unknown or unsupported label, a record without the
    fields its label requires or with others, an inconsistent observation,
    a per-actor sequence that is not 0, 1, 2, ..., emission ordinals that
    are not 1..N, increasing along each actor and after each cause, a cause
    received that no other actor sent or sent twice, lane messages not
    numbered 1, 2, ... on each side, more messages than the scope bounds, no
    record of a shard of the scope, or no terminal record.
``model-refused``
    TLC ran to its end on the trace specification (``MShardStopTrace.tla``)
    without coverage and found no legal execution of the model in the
    recorded order that consumes every record and ends in the observed
    terminal state, or found a safety invariant violated on the way.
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
an inconclusive check never satisfies it. ``--record`` runs the replay
tests that record R2, its planted missing re-drain and its failed
``stopped`` record (``cargo test -p mqttiumd --lib --features
model-trace,test-hooks r2_records``), requires each fixture's planted
defect and verdict, and requires the traces byte-identical to those kept
under ``models/shard-stop/trace/``; ``--update`` rewrites the kept traces,
only once every fixture got its verdict.

What an accepted trace shows: that recorded run, in its recorded order,
refines the model under these observations. Nothing about a branch no
recorded run took.

Standard library only; the pinned TLC jar is located by
``tools/formal/run_tlc.py``'s code.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import shutil
import subprocess  # nosec B404 - runs cargo and the pinned TLC with fixed argv
import sys
import tempfile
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

    actor: str  # "coord", "writer" or "shard"
    obs: frozenset[str]
    shard: bool = False
    kind: bool = False
    send: str | None = None  # "lane", "exit" or a fixed name
    recv: str | None = None


def _label(actor: str, obs: str = "", **rest) -> Label:
    return Label(actor, frozenset(obs.split()), **rest)


_SHARD_OBS = "inflight stopping"


@dataclass(frozen=True)
class Family:
    directory: Path
    model: str
    trace_module: str
    scope: dict
    planted: frozenset[str]
    labels: dict[str, Label]
    unsupported: dict[str, str]
    terminal: str
    mandatory: frozenset[str]
    invariants: tuple[str, ...]
    debts: frozenset[str] = field(default_factory=frozenset)
    # Observations recorded and type-checked, but compared with nothing:
    # MShardStop has no cancellation.
    diagnostic: frozenset[str] = field(default_factory=frozenset)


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
    planted=frozenset({"none", "skip-redrain", "stopped-write-fails"}),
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
    # The actions an accepted trace of the family must show, "ReDrain"
    # being a message received in the pass where the shard, after an Empty,
    # loaded its stop as true.
    mandatory=frozenset(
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
    ),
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

FAMILIES = {"shard-stop": SHARD_STOP}
RECORD_KEYS = frozenset({"actor", "seq", "ord", "action", "obs"})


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
    if not isinstance(scope, dict) or set(scope) != {*family.scope, "planted"}:
        raise Malformed(f"header: scope keys differ from {sorted({*family.scope, 'planted'})}")
    for key, value in family.scope.items():
        if not _same(scope[key], value):
            raise Malformed(f"header: scope {key} is {scope[key]!r}, not {value!r}")
    if scope["planted"] not in family.planted:
        raise Malformed(f"header: unknown planted defect {scope['planted']!r}")
    if not records:
        raise Malformed("no record: the projection onto the model is empty")
    actors: dict[str, list[dict]] = {}
    for number, row in enumerate(records, 2):
        _check_record(family, f"line {number}", row)
        actors.setdefault(row["actor"], []).append(row)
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
    for shard in family.scope["shards"]:
        if f"shard{shard}" not in actors:
            raise Malformed(f"shard{shard}: no record of a shard of the scope")
    if max(records, key=lambda row: row["ord"])["action"] != family.terminal:
        raise Malformed("the last record is not the outcome: truncated")
    if "coord" not in actors or actors["coord"][-1]["action"] != family.terminal:
        raise Malformed("the coordinator's last record is not the outcome: truncated")
    trace = Trace(family, scope, actors)
    _check_causes(trace)
    return trace


def _check_record(family: Family, where: str, row: dict) -> None:
    action = row.get("action")
    if action in family.unsupported:
        raise Malformed(f"{where}: {action} is unsupported: {family.unsupported[action]}")
    label = family.labels.get(action) if isinstance(action, str) else None
    if label is None:
        raise Malformed(f"{where}: no model action for label {action!r}")
    expected = set(RECORD_KEYS)
    for key, present in (
        ("shard", label.shard),
        ("kind", label.kind),
        ("send", label.send),
        ("recv", label.recv),
    ):
        if present:
            expected.add(key)
    if set(row) != expected:
        raise Malformed(f"{where}: {action} has keys {sorted(row)}, not {sorted(expected)}")
    actor = row["actor"]
    if label.actor == "shard":
        found = re.fullmatch(r"shard([1-9][0-9]*)", str(actor))
        if not found or int(found.group(1)) != row["shard"]:
            raise Malformed(f"{where}: {action} of actor {actor!r} for shard {row['shard']!r}")
    elif actor != label.actor:
        raise Malformed(f"{where}: {action} is a record of {label.actor}, not {actor!r}")
    _count(f"{where}: seq", row["seq"])
    _count(f"{where}: ord", row["ord"])
    shards = family.scope["shards"]
    if label.shard and row["shard"] not in shards:
        raise Malformed(f"{where}: shard {row['shard']!r} outside the scope")
    if label.kind and row["kind"] not in ("request", "control"):
        raise Malformed(f"{where}: lane kind {row['kind']!r}")
    obs = row["obs"]
    if not isinstance(obs, dict) or set(obs) != label.obs:
        raise Malformed(f"{where}: {action} observes {sorted(obs)}, not {sorted(label.obs)}")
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
            if not isinstance(value, list) or any(item not in shards for item in value):
                raise Malformed(f"{here}: {value!r}")
        elif key == "closed":
            if not isinstance(value, list) or any(
                not isinstance(item, list)
                or len(item) != 2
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
    for side in ("send", "recv"):
        expected_cause = getattr(label, side)
        if expected_cause is None:
            continue
        cause = row[side]
        if expected_cause == "lane":
            pattern = rf"lane{row['shard']}:[1-9][0-9]*"
        elif expected_cause == "exit":
            pattern = rf"exit{row['shard']}"
        else:
            pattern = re.escape(expected_cause)
        if not isinstance(cause, str) or not re.fullmatch(pattern, cause):
            raise Malformed(f"{where}: {action} {side} {cause!r}")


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


def _tla_record(row: dict, sends: dict[str, tuple[str, int]]) -> str:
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


def data_module(trace: Trace, coverage: bool) -> str:
    """The generated MShardStopTraceData: the trace as TLA+ values."""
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
    name = f"{trace.family.trace_module}Data"
    cases = "\n      [] ".join(
        f"a = {_tla(actor)} -> <<\n          "
        + ",\n          ".join(_tla_record(row, sends) for row in rows)
        + ">>"
        for actor, rows in sorted(trace.actors.items())
    )
    total = sum(len(rows) for rows in trace.actors.values())
    return (
        f"{'-' * 10} MODULE {name} {'-' * 10}\n"
        "\\* Generated by models/check_trace.py from a recorded trace.\n"
        "EXTENDS Integers\n"
        f"Actors == {_tla(set(trace.actors))}\n"
        f"Recs == [a \\in Actors |->\n    CASE {cases}]\n"
        f"Total == {total}\n"
        f"TOutcome == {_tla(outcome)}\n"
        f"TJoined == {_tla(joined)}\n"
        f"Mandatory == {_tla(set(trace.family.mandatory))}\n"
        f"Coverage == {_tla(coverage)}\n"
        f"{'=' * 40}\n"
    )


def config(trace: Trace) -> str:
    scope = trace.family.scope
    invariants = "\n    ".join((*trace.family.invariants, ACCEPTANCE))
    return (
        "SPECIFICATION TraceSpec\n"
        "CONSTANTS\n"
        f"    Shards = {_tla(set(scope['shards']))}\n"
        f"    LaneCap = {scope['lane_cap']}\n"
        f"    MaxSent = {scope['max_sent']}\n"
        "    AllowPanic = FALSE\n"
        '    Mutation = "None"\n'
        f"INVARIANTS\n    {invariants}\n"
        "CHECK_DEADLOCK FALSE\n"
    )


def run_tlc_process(java: str, jar: Path, directory: Path, module: str) -> TlcRun:
    """Run TLC once on ``module`` in ``directory``."""
    command = [
        java,
        "-XX:+UseParallelGC",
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


TRACE_DIR = SHARD_STOP.directory / "trace"
# Each recorded fixture: its planted defect and the verdict it must get.
RECORDED = {
    "r2.ndjson": ("none", "accepted"),
    "r2-skip-redrain.ndjson": ("skip-redrain", "model-refused"),
    "r2-stopped-fails.ndjson": ("stopped-write-fails", "model-refused"),
}


def judge_recorded(fresh: Path, kept: Path, update: bool) -> int:
    """Judge the traces recorded in ``fresh``; compare them with ``kept``,
    or, with ``update``, replace those once every fixture got its verdict."""
    failures = 0
    for name, (planted, expected) in RECORDED.items():
        path = fresh / name
        if not path.is_file():
            print(f"FAIL {name}: not recorded", file=sys.stderr)
            failures += 1
            continue
        text = path.read_text(encoding="utf-8")
        try:
            header = json.loads(text.split("\n", 1)[0])
            actual_planted = header["scope"]["planted"]
        except (ValueError, KeyError, TypeError):
            actual_planted = None
        verdict = judge(text)
        ok = verdict.kind == expected and actual_planted == planted
        failures += not ok
        print(
            f"{'ok  ' if ok else 'FAIL'} {name} (planted {actual_planted}): "
            f"{verdict.kind}, expected {expected}: {verdict.account}"
        )
    if failures:
        return 1
    for name in RECORDED:
        if update:
            shutil.copy(fresh / name, kept / name)
        elif not (kept / name).is_file() or (kept / name).read_bytes() != (
            fresh / name
        ).read_bytes():
            print(f"FAIL {name}: differs from the kept trace", file=sys.stderr)
            failures += 1
    return 1 if failures else 0


def record(update: bool) -> int:
    """Record R2 and its planted defects again, judge them, compare."""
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
            "r2_records",
            "--",
            "--test-threads",
            "1",
        ]
        done = subprocess.run(command, cwd=MQTTIUMD, env=env, check=False)  # nosec B603
        if done.returncode != 0:
            print("the recording tests failed", file=sys.stderr)
            return 1
        return judge_recorded(Path(out), TRACE_DIR, update)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("traces", nargs="*", type=Path, help="NDJSON traces to check")
    parser.add_argument(
        "--expect",
        choices=[kind for kind in VERDICTS if kind != "inconclusive"],
        default="accepted",
        help="the verdict each trace must get (default: accepted)",
    )
    parser.add_argument("--record", action="store_true", help="record R2 again and judge it")
    parser.add_argument(
        "--update", action="store_true", help="with --record: keep the new traces"
    )
    args = parser.parse_args(argv)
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
