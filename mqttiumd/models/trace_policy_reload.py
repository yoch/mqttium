"""The trace family ``policy-reload`` of ``check_trace.py`` (MPolicyReload).

The events of configuration reloads recorded from a deterministic replay
(``crates/mqttiumd/src/runtime_tests/reload_trace.rs``): the coordinator
and the threaded writer stepped on SQLite under the replay's frozen
clock. Its design is in ``models/policy-reload/README.md``, section "Trace
check". ``register`` is given the checker's module and returns the family,
its kept fixtures and the filter of the tests that record them.
"""

from __future__ import annotations

import re

NAME = "policy-reload"
_NEXT = ("signal", "scan", "progress", "untried", "wait")
_OUTCOMES = ("deferred", "more", "done")
_MANDATORY = frozenset(
    {
        "Begin",
        "Pending",
        "Answer",
        "Defer",
        "WaitRetry",
        "Tick",
        "Retry",
        "More",
        "Done",
        "Purge",
        "Hold",
        "QueueRevoke",
        "Revoked",
        "Complete",
        "NextEvent",
        "Release",
        "Quiet",
    }
)
_STATE = "gen pending event"
_EVENT = (
    "g swapped page_out pages purge_done retry blocked expired refused "
    "sessions unbound queued opening held"
).split()
_EVENT_FLAGS = frozenset({"swapped", "page_out", "purge_done", "retry", "blocked", "refused", "opening"})


def register(ct):
    def choice(where: str, value, allowed) -> str:
        if not isinstance(value, str) or value not in allowed:
            raise ct.Malformed(f"{where}: {value!r}")
        return value

    def event(where: str, value) -> None:
        if value is None:
            return
        if not isinstance(value, dict) or set(value) != set(_EVENT):
            raise ct.Malformed(f"{where}: not an event: {value!r}")
        for key in _EVENT:
            if key in _EVENT_FLAGS:
                ct._bool(f"{where}.{key}", value[key])
            else:
                ct._count(f"{where}.{key}", value[key])

    def check_obs(family, where: str, action: str, obs: dict) -> None:
        for key, value in obs.items():
            here = f"{where}: {action}.{key}"
            if key in ("gen", "g", "eg"):
                ct._count(here, value)
            elif key in ("pending", "immediate", "covers", "resumed", "removed"):
                ct._bool(here, value)
            elif key == "event":
                event(here, value)
            elif key == "next":
                choice(here, value, _NEXT)
            elif key == "due":
                if value is not None:
                    ct._count(here, value)
            elif key == "outcome":
                choice(here, value, _OUTCOMES)
            elif key == "purging":
                if value is not None:
                    ct._bool(here, value)
            else:
                raise ct.Malformed(f"{here}: unknown observation")

    def ordered(trace) -> list[dict]:
        return sorted(
            (row for rows in trace.actors.values() for row in rows), key=lambda r: r["ord"]
        )

    def check_trace(trace) -> None:
        rows = ordered(trace)
        sighups = sum(row["action"] == "Sighup" for row in rows)
        if sighups not in (1, 2):
            raise ct.Malformed(f"{sighups} SIGHUPs: the model raises one or two")
        if rows[0]["actor"] != "coord" or rows[0]["action"] != "Head":
            raise ct.Malformed("the record does not begin with a coordinator pass")
        if rows[0]["obs"]["event"] is not None or rows[0]["obs"]["pending"]:
            raise ct.Malformed("the record begins with an event under way")
        if sum(row["action"] == "Connect" for row in rows) > 1:
            raise ct.Malformed("more than one touched CONNECT: beyond the model")
        defers = sum(row["obs"].get("outcome") == "deferred" for row in rows)
        if defers > 2:
            raise ct.Malformed(f"{defers} deferred pages: beyond the model")
        pages = page_counts(rows)
        if any(count not in (1, 2) for count in pages.values()) or len(set(pages.values())) > 1:
            raise ct.Malformed(f"pages per event {pages}: the model has one count, 1 or 2")
        for row in rows:
            ev = row["obs"].get("event")
            if ev is not None and (ev["sessions"] > 1 or ev["held"] > 1):
                raise ct.Malformed(
                    f"{row['action']}: {ev['sessions']} sessions removed, {ev['held']} "
                    "CONNECTs held: the model has one of each"
                )

    def page_counts(rows) -> dict[int, int]:
        """The pages each event's purge answered, by generation."""
        counts: dict[int, int] = {}
        for row in rows:
            if row["action"] == "Exec" and row["obs"]["outcome"] != "deferred":
                counts[row["obs"]["g"]] = counts.get(row["obs"]["g"], 0) + 1
        return counts

    def flag(value) -> int:
        return -1 if value is None else int(value)

    def record(row: dict) -> str:
        obs = row["obs"]
        ev = obs.get("event") or {}
        fields = {
            "label": row["action"],
            "ord": row["ord"],
            "send": "send" in row,
            "recv": "recv" in row,
            "gen": obs.get("gen", 0),
            "pending": obs.get("pending", False),
            "active": bool(ev),
            "g": ev.get("g", 0),
            "swapped": ev.get("swapped", False),
            "pageOut": ev.get("page_out", False),
            "pages": ev.get("pages", 0),
            "purgeDone": ev.get("purge_done", False),
            "retry": ev.get("retry", False),
            "blocked": ev.get("blocked", False),
            "expired": ev.get("expired", 0),
            "refused": ev.get("refused", False),
            "sessions": ev.get("sessions", 0),
            "unbound": ev.get("unbound", 0),
            "queued": ev.get("queued", 0),
            "opening": ev.get("opening", False),
            "held": ev.get("held", 0),
            "next": obs.get("next", ""),
            "immediate": obs.get("immediate", False),
            "due": -1 if obs.get("due") is None else obs["due"],
            "covers": obs.get("covers", True),
            "eg": obs.get("g", 0) if row["actor"] == "writer" else 0,
            "resumed": obs.get("resumed", False),
            "outcome": obs.get("outcome", ""),
            "removed": obs.get("removed", False),
            "purging": flag(obs.get("purging")) if "purging" in obs else -1,
        }
        return "[" + ", ".join(f"{key} |-> {ct._tla(value)}" for key, value in fields.items()) + "]"

    def data(trace, coverage: bool) -> str:
        base = ordered(trace)[0]["obs"]["gen"]
        return ct._recs(trace, record) + f"GenBase == {base}\n" + ct._coverage(trace, coverage)

    def constants(trace) -> str:
        rows = ordered(trace)
        pages = page_counts(rows)
        removed = any(
            (row["obs"].get("event") or {}).get("sessions", 0) > 0
            or (row["obs"].get("event") or {}).get("opening", False)
            for row in rows
        )
        return (
            f"    MaxGen = {sum(row['action'] == 'Sighup' for row in rows)}\n"
            f"    Pages = {max(pages.values(), default=1)}\n"
            f"    MaxDefers = {sum(row['obs'].get('outcome') == 'deferred' for row in rows)}\n"
            "    MaxFills = 0\n"
            "    MaxRefusals = 0\n"
            "    MaxLcFills = 0\n"
            "    Claims = FALSE\n"
            "    Sweep = FALSE\n"
            f"    Removed = {ct._tla(removed)}\n"
            f"    Touched = {ct._tla(any(row['action'] == 'Connect' for row in rows))}\n"
            "    Wills = FALSE\n"
            "    Frames = FALSE\n"
            "    AllowReadFail = FALSE\n"
            '    Mutation = "none"\n'
        )

    coord_obs = _STATE
    page = re.compile(r"page:[1-9][0-9]*")
    answer = re.compile(r"answer:[1-9][0-9]*")
    family = ct.Family(
        directory=ct.MODELS / "policy-reload",
        model="MPolicyReload",
        trace_module="MPolicyReloadTrace",
        scope={
            "replay": "policy-reload-trace",
            "store": "sqlite",
            "k": 0,
            "from": "the run at rest after its set-up, the coordinator about to make a pass",
            "to": "the run at rest, no event under way",
            "order": "one thread: emission order",
        },
        variants=(
            {"run": "full", "planted": "none"},
            {"run": "full", "planted": "no-fence-on-deferral"},
            {"run": "one-page", "planted": "none"},
        ),
        labels={
            "Head": ct._label("coord", coord_obs, recv=answer, optional=frozenset({"recv"})),
            "Step": ct._label("coord", coord_obs, send=page, optional=frozenset({"send"})),
            "Drain": ct._label("coord", coord_obs + " next immediate due covers"),
            "Exec": ct._label("writer", "g resumed outcome removed purging", recv=page),
            "Deliver": ct._label("writer", "g", send=answer),
            "Sighup": ct._label("env"),
            "Tick": ct._label("env"),
            "Quiet": ct._label("env"),
            "Connect": ct._label("client"),
        },
        unsupported={},
        terminal="Quiet",
        terminal_actor="env",
        mandatory=lambda _scope: _MANDATORY,
        invariants=(
            "TypeOK",
            "NoForbiddenClaim",
            "OldPolicyAdmitsBeforePurge",
            "NoTouchedConnectAdmittedDuringReload",
            "NoRemovedSessionAfterEventEnd",
            "NoWillPublishedDuringEvent",
            "OneEventAtATime",
            "WaitBoundCoversRetry",
            "NoSleepOverImmediateWork",
            "NoSweepAnswerDiscarded",
            "RespMatchesActiveEvent",
        ),
        check_obs=check_obs,
        check_trace=check_trace,
        data=data,
        constants=constants,
    )
    replay = "policy-reload-trace"
    recorded = {
        "reload.ndjson": ct.Fixture(
            NAME, {"replay": replay, "run": "full", "planted": "none"}, "accepted"
        ),
        "reload-no-fence-on-deferral.ndjson": ct.Fixture(
            NAME,
            {"replay": replay, "run": "full", "planted": "no-fence-on-deferral"},
            "model-refused",
        ),
        "reload-one-page.ndjson": ct.Fixture(
            NAME, {"replay": replay, "run": "one-page", "planted": "none"}, "coverage-refused"
        ),
    }
    return family, family.directory / "trace", recorded, ("reload_records",)
