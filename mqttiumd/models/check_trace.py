"""Check a recorded runtime trace against its TLA+ model, fail-closed.

Run from ``mqttiumd/``::

    python models/check_trace.py models/shard-stop/trace/r2.ndjson
    python models/check_trace.py --refused models/shard-stop/trace/r2-skip-redrain.ndjson
    python models/check_trace.py --record      # record R2 again, check, compare

A trace (ADR 0072 §4) is NDJSON: a header ``{"schema": "mqttiumd-trace/v1",
"family", "scope"}``, then one record per step of an actor of the runtime,
built under the test-only feature ``model-trace`` (``src/model_trace.rs``).
One family is known, ``shard-stop`` (``models/shard-stop/README.md``,
"Trace check", is its design: scope, linearisation points, stutters,
observations).

The check has two stages, and a trace is accepted only when both accept it:

1. This script refuses, before TLC, a trace whose schema or family is
   unknown, whose scope differs from the family's, that has an unknown
   label, a record without the fields its label requires or with others, a
   per-actor sequence that is not 0, 1, 2, ..., a cause received that no
   other actor sent or sent twice, lane messages not numbered 1, 2, ... in
   order on each side, more messages than the scope bounds, no record of a
   shard of the scope, or no terminal record of the coordinator.
2. TLC runs the family's trace specification (``MShardStopTrace.tla``) on a
   data module generated from the trace: every interleaving of the actors'
   sequences that respects the causes, each record the model action its
   label names conjoined with what it observed. TLC must report exactly
   ``TraceNotAccepted`` violated: some interleaving consumed every record,
   reached the observed outcome and joins and witnessed every mandatory
   action, and none broke a safety invariant first. Anything else (no
   violation, another invariant, an error, a time-out) is a refusal.

``--refused`` inverts the exit status: a trace of a wrong behaviour must be
refused. ``--record`` runs the replay tests that record R2 and its planted
missing re-drain (``cargo test -p mqttiumd --lib --features
model-trace,test-hooks r2_records``), checks that the first is accepted and
the second refused, and requires both to be byte-identical to the traces
kept under ``models/shard-stop/trace/`` (``--update`` rewrites them).

What an accepted trace shows: that run refines the model, under these
observations. Nothing about a branch no recorded run took.

Standard library only; TLC is run by ``tools/formal/run_tlc.py``'s code.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import shutil
import subprocess  # nosec B404 - runs cargo with a fixed argv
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


@dataclass(frozen=True)
class Label:
    """What a record of this label carries besides actor, seq and action."""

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
    shards: tuple[int, ...]
    lane_cap: int
    max_sent: int
    labels: dict[str, Label]
    terminal: frozenset[str]
    mandatory: frozenset[str]
    invariants: tuple[str, ...]
    debts: frozenset[str] = field(default_factory=frozenset)


SHARD_STOP = Family(
    directory=MODELS / "shard-stop",
    model="MShardStop",
    trace_module="MShardStopTrace",
    shards=(1, 2),
    lane_cap=4096,
    max_sent=2,
    labels={
        "CoordSend": _label("coord", shard=True, send="lane"),
        "CoordRequestStop": _label("coord", "stop", shard=True),
        "StopLoadEntry": _label("shard", _SHARD_OBS + " stop", shard=True),
        "LaneEmpty": _label("shard", _SHARD_OBS, shard=True),
        "StopLoad": _label("shard", _SHARD_OBS + " stop", shard=True),
        "LaneRecv": _label("shard", _SHARD_OBS, shard=True, recv="lane"),
        "ShardStopping": _label("shard", _SHARD_OBS, shard=True),
        "ShardExitOk": _label(
            "shard", _SHARD_OBS + " cancelled debts", shard=True, send="exit"
        ),
        "CoordJoin": _label("coord", "exit", shard=True, recv="exit"),
        "CoordJoinsDone": _label("coord", "left_running"),
        "WriterRequestStop": _label("coord", "closed"),
        "CloseLane": _label("coord", "closed", shard=True, kind=True),
        "WriterAcceptStop": _label("coord", "closed", send="writer-stop"),
        "WriterConsumeStop": _label(
            "writer", recv="writer-stop", send="writer-stopped"
        ),
        "StoppedRead": _label("coord", recv="writer-stopped"),
        "WriterJoin": _label("coord", "result"),
        "CoordReport": _label("coord", "outcome"),
        "CoordWriterIncomplete": _label("coord", "code"),
    },
    terminal=frozenset({"CoordReport", "CoordWriterIncomplete"}),
    # The actions an accepted trace of the family must show, "ReDrain"
    # being a message received after the shard observed its stop.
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
)

FAMILIES = {"shard-stop": SHARD_STOP}
SCOPE_KEYS = frozenset({"shards", "lane_cap", "max_sent", "replay", "planted", "from", "to"})
RECORD_KEYS = frozenset({"actor", "seq", "action", "obs"})


class Refused(Exception):
    """The trace is refused; the message says why."""


@dataclass
class Trace:
    family: Family
    scope: dict
    # Each actor's records, in the order of its sequence numbers.
    actors: dict[str, list[dict]]


def _bool(where: str, value) -> bool:
    if not isinstance(value, bool):
        raise Refused(f"{where}: not a boolean: {value!r}")
    return value


def _count(where: str, value) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise Refused(f"{where}: not a count: {value!r}")
    return value


def parse(text: str) -> Trace:
    """Read a trace and run every check of stage 1."""
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    if not lines:
        raise Refused("empty trace")
    rows = []
    for number, line in enumerate(lines, 1):
        try:
            row = json.loads(line)
        except ValueError as error:
            raise Refused(f"line {number}: not JSON: {error}") from error
        if not isinstance(row, dict):
            raise Refused(f"line {number}: not an object")
        rows.append(row)
    header, records = rows[0], rows[1:]
    if set(header) != {"schema", "family", "scope"}:
        raise Refused(f"header: keys {sorted(header)}, not schema, family and scope")
    if header["schema"] != SCHEMA:
        raise Refused(f"header: unknown schema {header['schema']!r}")
    family = FAMILIES.get(header["family"])
    if family is None:
        raise Refused(f"header: unknown family {header['family']!r}")
    scope = header["scope"]
    if not isinstance(scope, dict) or set(scope) != SCOPE_KEYS:
        raise Refused(f"header: scope keys differ from {sorted(SCOPE_KEYS)}")
    if (
        scope["shards"] != list(family.shards)
        or scope["lane_cap"] != family.lane_cap
        or scope["max_sent"] != family.max_sent
    ):
        raise Refused(f"header: scope {scope} is not the family's")
    if not records:
        raise Refused("no record: the projection onto the model is empty")
    actors: dict[str, list[dict]] = {}
    for number, row in enumerate(records, 2):
        _check_record(family, f"line {number}", row)
        actors.setdefault(row["actor"], []).append(row)
    for actor, rows_of in actors.items():
        rows_of.sort(key=lambda row: row["seq"])
        seqs = [row["seq"] for row in rows_of]
        if seqs != list(range(len(rows_of))):
            raise Refused(f"{actor}: sequence {seqs} is not 0, 1, 2, ...")
    for shard in family.shards:
        if f"shard{shard}" not in actors:
            raise Refused(f"shard{shard}: no record of a shard of the scope")
    if "coord" not in actors or actors["coord"][-1]["action"] not in family.terminal:
        raise Refused("the coordinator's last record is not a terminal one: truncated")
    trace = Trace(family, scope, actors)
    _check_causes(trace)
    return trace


def _check_record(family: Family, where: str, row: dict) -> None:
    action = row.get("action")
    label = family.labels.get(action) if isinstance(action, str) else None
    if label is None:
        raise Refused(f"{where}: no model action for label {action!r}")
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
        raise Refused(f"{where}: {action} has keys {sorted(row)}, not {sorted(expected)}")
    actor = row["actor"]
    if label.actor == "shard":
        found = re.fullmatch(r"shard([1-9][0-9]*)", str(actor))
        if not found or int(found.group(1)) != row["shard"]:
            raise Refused(f"{where}: {action} of actor {actor!r} for shard {row['shard']!r}")
    elif actor != label.actor:
        raise Refused(f"{where}: {action} is a record of {label.actor}, not {actor!r}")
    _count(f"{where}: seq", row["seq"])
    if label.shard and row["shard"] not in family.shards:
        raise Refused(f"{where}: shard {row['shard']!r} outside the scope")
    if label.kind and row["kind"] not in ("request", "control"):
        raise Refused(f"{where}: lane kind {row['kind']!r}")
    obs = row["obs"]
    if not isinstance(obs, dict) or set(obs) != label.obs:
        raise Refused(f"{where}: {action} observes {sorted(obs)}, not {sorted(label.obs)}")
    for key, value in obs.items():
        here = f"{where}: {action}.{key}"
        if key in ("inflight", "closed"):
            _count(here, value)
        elif key in ("stopping", "stop", "cancelled", "left_running"):
            _bool(here, value)
        elif key == "debts":
            if not isinstance(value, dict) or set(value) != family.debts:
                raise Refused(f"{here}: not the debts {sorted(family.debts)}")
            for debt, amount in value.items():
                if debt.endswith("_empty"):
                    _bool(f"{here}.{debt}", amount)
                else:
                    _count(f"{here}.{debt}", amount)
        elif key in ("exit", "result"):
            if value not in ("ok", "err"):
                raise Refused(f"{here}: {value!r}")
        elif key == "outcome":
            if value not in ("clean", "incomplete"):
                raise Refused(f"{here}: {value!r}")
        elif not isinstance(value, str):
            raise Refused(f"{here}: {value!r}")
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
            raise Refused(f"{where}: {action} {side} {cause!r}")


def _check_causes(trace: Trace) -> None:
    sends: dict[str, tuple[str, int]] = {}
    for actor, rows in trace.actors.items():
        for index, row in enumerate(rows, 1):
            if "send" in row:
                if row["send"] in sends:
                    raise Refused(f"{actor}: {row['send']} sent twice")
                sends[row["send"]] = (actor, index)
    received: set[str] = set()
    for actor, rows in trace.actors.items():
        for row in rows:
            if "recv" not in row:
                continue
            cause = row["recv"]
            if cause not in sends or sends[cause][0] == actor:
                raise Refused(f"{actor}: receives {cause}, which no other actor sent")
            if cause in received:
                raise Refused(f"{actor}: {cause} received twice")
            received.add(cause)
    for shard in trace.family.shards:
        for actor, side in (("coord", "send"), (f"shard{shard}", "recv")):
            numbers = [
                int(row[side].split(":")[1])
                for row in trace.actors.get(actor, [])
                if side in row and row[side].startswith(f"lane{shard}:")
            ]
            if numbers != list(range(1, len(numbers) + 1)):
                raise Refused(f"{actor}: lane {shard} messages numbered {numbers}")
            if side == "send" and len(numbers) > trace.family.max_sent:
                raise Refused(f"lane {shard}: {len(numbers)} messages, beyond the scope")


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
        "shard": row.get("shard", 0),
        "kind": row.get("kind", ""),
        "after": {sends[row["recv"]]} if "recv" in row else set(),
        "inflight": obs.get("inflight", -1),
        "stopping": flag("stopping"),
        "stop": flag("stop"),
        "cancelled": flag("cancelled"),
        "debts": debts,
        "exit": obs.get("exit", ""),
        "leftRunning": flag("left_running"),
        "closed": obs.get("closed", -1),
        "result": obs.get("result", ""),
        "outcome": obs.get("outcome", ""),
    }
    return "[" + ", ".join(f"{key} |-> {_tla(value)}" for key, value in fields.items()) + "]"


def data_module(trace: Trace) -> str:
    """The generated MShardStopTraceData: the trace as TLA+ values."""
    sends = {
        row["send"]: (actor, index)
        for actor, rows in trace.actors.items()
        for index, row in enumerate(rows, 1)
        if "send" in row
    }
    coord = trace.actors["coord"]
    last = coord[-1]
    outcome = last["obs"]["outcome"] if last["action"] == "CoordReport" else "incomplete"
    joined = {row["shard"] for row in coord if row["action"] == "CoordJoin"}
    name = f"{trace.family.trace_module}Data"
    cases = "\n      [] ".join(
        f"a = {_tla(actor)} -> <<\n          "
        + ",\n          ".join(_tla_record(row, sends) for row in rows)
        + ">>"
        for actor, rows in sorted(trace.actors.items())
    )
    return (
        f"{'-' * 10} MODULE {name} {'-' * 10}\n"
        "\\* Generated by models/check_trace.py from a recorded trace.\n"
        "EXTENDS Integers\n"
        f"Actors == {_tla(set(trace.actors))}\n"
        f"Recs == [a \\in Actors |->\n    CASE {cases}]\n"
        f"TOutcome == {_tla(outcome)}\n"
        f"TJoined == {_tla(joined)}\n"
        f"Mandatory == {_tla(set(trace.family.mandatory))}\n"
        f"{'=' * 40}\n"
    )


def config(trace: Trace) -> str:
    family = trace.family
    shards = _tla(set(family.shards))
    invariants = "\n    ".join((*family.invariants, ACCEPTANCE))
    return (
        "SPECIFICATION TraceSpec\n"
        "CONSTANTS\n"
        f"    Shards = {shards}\n"
        f"    LaneCap = {family.lane_cap}\n"
        f"    MaxSent = {family.max_sent}\n"
        "    AllowPanic = FALSE\n"
        '    Mutation = "None"\n'
        f"INVARIANTS\n    {invariants}\n"
        "CHECK_DEADLOCK FALSE\n"
    )


def model_check(trace: Trace) -> str:
    """Run stage 2; return TLC's account, or raise Refused."""
    java = shutil.which("java")
    if java is None:
        raise Refused("java is required to run TLC: nothing was checked")
    family = trace.family
    with tempfile.TemporaryDirectory(prefix="mqttiumd-trace-") as work:
        directory = Path(work)
        shutil.copy(family.directory / f"{family.model}.tla", directory)
        shutil.copy(family.directory / "trace" / f"{family.trace_module}.tla", directory)
        (directory / f"{family.trace_module}Data.tla").write_text(data_module(trace))
        cfg = directory / f"{family.trace_module}.cfg"
        cfg.write_text(config(trace))
        check = run_tlc.Check(
            model=family.trace_module,
            module=directory / f"{family.trace_module}.tla",
            config=cfg,
            expect="violation",
            invariant=ACCEPTANCE,
        )
        outcome = run_tlc.run_check(check, run_tlc.tla2tools_jar(), java)
    states = f"{outcome.distinct_states} distinct states"
    if outcome.kind == "violation" and outcome.invariant == ACCEPTANCE:
        return f"accepted by TLC ({states})"
    if outcome.kind == "pass":
        raise Refused(f"the model refused it: no interleaving accepts the trace ({states})")
    if outcome.kind == "violation":
        raise Refused(f"the model refused it: {outcome.invariant} violated ({states})")
    raise Refused(f"TLC ended with {outcome.kind}:\n{outcome.output[-2000:]}")


def check_text(text: str) -> str:
    """Accept a trace or raise Refused; return how it was accepted."""
    return model_check(parse(text))


def check_file(path: Path) -> tuple[bool, str]:
    try:
        return True, check_text(path.read_text(encoding="utf-8"))
    except Refused as refusal:
        return False, str(refusal)


TRACE_DIR = SHARD_STOP.directory / "trace"
RECORDED = {"r2.ndjson": True, "r2-skip-redrain.ndjson": False}


def record(update: bool) -> int:
    """Record R2 and its planted defect again, check both, compare."""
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
        failures = 0
        for name, accept in RECORDED.items():
            fresh = Path(out) / name
            if not fresh.is_file():
                print(f"{name}: not recorded", file=sys.stderr)
                failures += 1
                continue
            accepted, account = check_file(fresh)
            ok = accepted == accept
            failures += not ok
            verdict = "accepted" if accepted else "refused"
            print(f"{'ok  ' if ok else 'FAIL'} {name}: {verdict}: {account}")
            kept = TRACE_DIR / name
            if update:
                shutil.copy(fresh, kept)
            elif not kept.is_file() or kept.read_bytes() != fresh.read_bytes():
                print(f"FAIL {name}: differs from {kept.relative_to(MQTTIUMD)}", file=sys.stderr)
                failures += 1
    return 1 if failures else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("traces", nargs="*", type=Path, help="NDJSON traces to check")
    parser.add_argument("--refused", action="store_true", help="each trace must be refused")
    parser.add_argument("--record", action="store_true", help="record R2 again and check it")
    parser.add_argument("--update", action="store_true", help="with --record: keep the new traces")
    args = parser.parse_args(argv)
    if args.record:
        return record(args.update)
    if not args.traces:
        parser.error("no trace given")
    failures = 0
    for path in args.traces:
        accepted, account = check_file(path)
        ok = accepted != args.refused
        failures += not ok
        verdict = "accepted" if accepted else "refused"
        print(f"{'ok  ' if ok else 'FAIL'} {path}: {verdict}: {account}")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
