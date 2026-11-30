"""Wire witnesses of the conformance gate: a strict TOML subset compiled into
the compatibility bench's own steps.

A witness file (`conformance/witnesses/<area>-<what>-vN.toml`) holds:

- `scenario`: the scenario name, `area/what-vN` as `tests/compat/dsl.py`
  checks it (an area of `dsl.AREAS`, `-v4` or `-v5`); `doc`: one paragraph;
- `[[step]]` tables, played in order, each with `do` one of:
  - `connect`: `conn`, `client_id`, optional `properties` (MQTT 5 only,
    names of `mqttwire.PROPERTIES`), `clean` (default true), `stimulus` (a
    mark on the recorded CONNECT) and `mark` (on the CONNACK read);
  - `subscribe`: `conn`, `packet_id`, `filters` as `[topic, options byte]`
    pairs (a topic may be `{ fill = "f", length = N }`, N copies of one
    character, for a filter longer than a profile), `mark` (on the SUBACK
    read);
  - `publish`: `conn`, `topic`, `payload`, `qos` 0 (followed by a
    PINGREQ/PINGRESP fence) or 1 (with `packet_id`, read up to its PUBACK),
    `stimulus` (a mark on the recorded PUBLISH) and `mark` (on the PINGRESP
    or PUBACK read);
  - `drain`: `conn`, `count`, `mark`: `dsl.drain`, which acknowledges each
    QoS 1 PUBLISH as it reads it;
- `[[assertion]]` tables: `name` (no `#`), `statement` (an identifier of the
  protocol version's statement index), `requires` (one line), `check` one of
  the closed set below and its fields.

Unknown fields, actions, checks and properties, a property at protocol level
4, a mark used twice, a connection used before `connect`, and an assertion
reading a mark no step sets are refused (`WitnessError`).

Checks. Each returns a guard (were the packets it judges reached, decoded
whole at the connection's level, after the stimulus it names was sent as
declared) and, when the guard holds, a verdict with a reason:

- `connack-omits`: `property`, `connections` as `[stimulus mark, CONNACK
  mark]` pairs. Guard: the stimulus is a CONNECT and the record a successful
  decoded CONNACK. Check: the CONNACK has no such property.
- `outbound-aliases`: `rule` (`none`, `nonzero`, `within-maximum`), `sent`
  (stimulus marks of the publisher's PUBLISH packets) and `subscribers` as
  `[CONNECT stimulus mark, drain mark]` pairs. Guard: the drain read exactly
  one decoded PUBLISH per sent message. Check, per subscriber, with an alias
  map the checker keeps itself: the rule on every Topic Alias (`none`: none
  at all; `nonzero`: never 0; `within-maximum`: at most the Topic Alias
  Maximum of that subscriber's own recorded CONNECT), then every effective
  topic name (the topic, or the one its alias stands for) and payload is one
  of the messages sent, each once. A rule broken gives the reason
  `rule:<rule>`; a wrong effective topic or payload `consistency`.
- `suback-codes`: `suback` (the mark of a subscribe step), `codes` (the
  exact list expected). Guard: the record is one decoded SUBACK at the
  connection's level, with the Packet Identifier of that step and one code
  per filter it sent. Check: the codes are the expected ones, in order; any
  other list gives the reason `codes`.
"""
from __future__ import annotations

import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent
COMPAT = HERE.parent / "tests" / "compat"
if str(COMPAT) not in sys.path:
    sys.path.insert(0, str(COMPAT))

import dsl  # noqa: E402
import mqttwire as wire  # noqa: E402


class WitnessError(ValueError):
    """The witness file is not in the accepted subset."""


PROPERTY_NAMES = {name: kind for name, kind in wire.PROPERTIES.values()}
STEP_FIELDS = {
    "connect": ({"do", "conn", "client_id"}, {"properties", "clean", "stimulus", "mark"}),
    "subscribe": ({"do", "conn", "packet_id", "filters"}, {"mark"}),
    "publish": ({"do", "conn", "topic", "payload", "qos"}, {"packet_id", "stimulus", "mark"}),
    "drain": ({"do", "conn", "count"}, {"mark"}),
}
CHECK_FIELDS = {
    "connack-omits": {"property", "connections"},
    "outbound-aliases": {"rule", "sent", "subscribers"},
    "suback-codes": {"suback", "codes"},
}
ASSERTION_FIELDS = {"name", "statement", "requires", "check"}
RULES = ("none", "nonzero", "within-maximum")
TOP_FIELDS = {"scenario", "doc", "step", "assertion"}


@dataclass(frozen=True)
class Assertion:
    name: str
    statement: str
    requires: str
    check: str
    fields: dict

    @property
    def marks(self) -> list[str]:
        if self.check == "connack-omits":
            return [mark for pair in self.fields["connections"] for mark in pair]
        if self.check == "suback-codes":
            return [self.fields["suback"]]
        return list(self.fields["sent"]) + [mark for pair in self.fields["subscribers"] for mark in pair]


@dataclass(frozen=True)
class Witness:
    path: Path
    name: str
    version: str
    level: int
    scenario: object  # dsl.Scenario
    assertions: dict
    subscriptions: dict  # SUBACK mark -> (packet identifier, filter count)


def _expect(condition: bool, message: str) -> None:
    if not condition:
        raise WitnessError(message)


def _text(value, what: str) -> str:
    _expect(isinstance(value, str) and value.strip() != "", f"{what} must be a non-empty string")
    return value


def _int(value, what: str, low: int, high: int) -> int:
    _expect(type(value) is int and low <= value <= high, f"{what} must be an integer in {low}..{high}")
    return value


def _properties(value, level: int, where: str) -> dict:
    _expect(isinstance(value, dict), f"{where}: properties must be a table")
    _expect(level == 5 or not value, f"{where}: properties exist at protocol level 5 only")
    for name, item in value.items():
        _expect(name in PROPERTY_NAMES, f"{where}: unknown property {name!r}")
        kind = PROPERTY_NAMES[name]
        _expect(kind in ("byte", "u16", "u32", "varint"), f"{where}: property {name} is not a number")
        _int(item, f"{where}: property {name}", 0, {"byte": 0xFF, "u16": 0xFFFF}.get(kind, 0xFFFFFFFF))
    return dict(value)


def load(path: Path, known_statements=None) -> Witness:
    """Read, check and compile one witness file. `known_statements` maps a
    protocol version to the identifiers of its statement index."""
    try:
        document = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError, UnicodeDecodeError) as error:
        raise WitnessError(f"{path.name}: not readable TOML: {error}") from error
    unknown = set(document) - TOP_FIELDS
    _expect(not unknown, f"{path.name}: unknown field(s) {sorted(unknown)}")
    name = _text(document.get("scenario"), f"{path.name}: scenario")
    doc = _text(document.get("doc"), f"{name}: doc")
    suffix = name.rsplit("-", 1)[-1]
    _expect(suffix in dsl.VERSIONS, f"{name}: the scenario name ends in -v4 or -v5")
    version = dsl.VERSIONS[suffix]
    level = 5 if version == "5.0" else 4
    steps_in = document.get("step")
    _expect(isinstance(steps_in, list) and steps_in, f"{name}: at least one [[step]]")
    steps: list = []
    marks: set[str] = set()
    connected: set[str] = set()
    subscriptions: dict = {}

    def new_mark(value, where):
        mark = _text(value, f"{where}: mark")
        _expect("#" not in mark, f"{where}: a mark has no #")
        _expect(mark not in marks, f"{where}: mark {mark!r} is used twice")
        marks.add(mark)
        return dsl.mark(mark)

    for index, step in enumerate(steps_in):
        where = f"{name} step {index + 1}"
        _expect(isinstance(step, dict), f"{where}: a step is a table")
        action = step.get("do")
        _expect(action in STEP_FIELDS, f"{where}: unknown action {action!r}")
        required, optional = STEP_FIELDS[action]
        missing, extra = required - set(step), set(step) - required - optional
        _expect(not missing, f"{where}: missing field(s) {sorted(missing)}")
        _expect(not extra, f"{where}: unknown field(s) {sorted(extra)} for {action}")
        conn = _text(step["conn"], f"{where}: conn")
        if action == "connect":
            props = _properties(step.get("properties", {}), level, where)
            clean = step.get("clean", True)
            _expect(type(clean) is bool, f"{where}: clean is true or false")
            data = wire.connect(_text(step["client_id"], f"{where}: client_id"), level=level, clean=clean,
                                props=props or None)
            steps += [dsl.open_(conn, level), dsl.send(conn, data)]
            if "stimulus" in step:
                steps.append(new_mark(step["stimulus"], where))
            steps.append(dsl.recv(conn))
            if "mark" in step:
                steps.append(new_mark(step["mark"], where))
            connected.add(conn)
            continue
        _expect(conn in connected, f"{where}: {conn} is used before its connect step")
        if action == "subscribe":
            filters = step["filters"]
            _expect(isinstance(filters, list) and filters, f"{where}: filters is a non-empty list")
            pairs = []
            for item in filters:
                _expect(isinstance(item, list) and len(item) == 2, f"{where}: a filter is [topic, options byte]")
                topic = item[0]
                if isinstance(topic, dict):
                    _expect(set(topic) == {"fill", "length"}, f"{where}: a long filter is {{fill, length}}")
                    fill = _text(topic["fill"], f"{where}: fill")
                    _expect(len(fill) == 1, f"{where}: fill is one character")
                    topic = fill * _int(topic["length"], f"{where}: length", 1, 0xFFFF)
                pairs.append((_text(topic, f"{where}: filter"), _int(item[1], f"{where}: options byte", 0, 255)))
            packet_id = _int(step["packet_id"], f"{where}: packet_id", 1, 0xFFFF)
            steps += dsl.subscribe(conn, packet_id, pairs, level=level)
            if "mark" in step:
                subscriptions[step["mark"]] = (packet_id, len(pairs))
        elif action == "publish":
            qos = _int(step["qos"], f"{where}: qos", 0, 1)
            topic = _text(step["topic"], f"{where}: topic")
            payload = step["payload"]
            _expect(isinstance(payload, str), f"{where}: payload is a string")
            if qos == 0:
                _expect("packet_id" not in step, f"{where}: a QoS 0 PUBLISH has no packet_id")
                steps.append(dsl.send(conn, wire.publish(topic, payload.encode(), level=level)))
                if "stimulus" in step:
                    steps.append(new_mark(step["stimulus"], where))
                steps += [dsl.send(conn, wire.pingreq()), dsl.recv(conn)]
            else:
                _expect("packet_id" in step, f"{where}: a QoS 1 PUBLISH has a packet_id")
                packet_id = _int(step["packet_id"], f"{where}: packet_id", 1, 0xFFFF)
                steps.append(dsl.send(conn, wire.publish(topic, payload.encode(), qos=1, packet_id=packet_id,
                                                         level=level)))
                if "stimulus" in step:
                    steps.append(new_mark(step["stimulus"], where))
                steps.append(dsl.recv(conn))
        elif action == "drain":
            steps.append(dsl.drain(conn, _int(step["count"], f"{where}: count", 1, 10_000)))
        if "mark" in step:
            steps.append(new_mark(step["mark"], where))

    assertions: dict[str, Assertion] = {}
    assertions_in = document.get("assertion")
    _expect(isinstance(assertions_in, list) and assertions_in, f"{name}: at least one [[assertion]]")
    for index, item in enumerate(assertions_in):
        where = f"{name} assertion {index + 1}"
        _expect(isinstance(item, dict), f"{where}: an assertion is a table")
        check = item.get("check")
        _expect(check in CHECK_FIELDS, f"{where}: unknown check {check!r}")
        expected = ASSERTION_FIELDS | CHECK_FIELDS[check]
        missing, extra = expected - set(item), set(item) - expected
        _expect(not missing, f"{where}: missing field(s) {sorted(missing)}")
        _expect(not extra, f"{where}: unknown field(s) {sorted(extra)} for {check}")
        label = _text(item["name"], f"{where}: name")
        _expect("#" not in label, f"{where}: an assertion is named without #")
        _expect(label not in assertions, f"{where}: assertion {label!r} is defined twice")
        statement = _text(item["statement"], f"{where}: statement")
        if known_statements is not None:
            _expect(statement in known_statements.get(version, ()),
                    f"{where}: {statement} is not a statement of MQTT {version}")
        requires = _text(item["requires"], f"{where}: requires")
        _expect("\n" not in requires, f"{where}: requires is one line")
        fields = {key: item[key] for key in CHECK_FIELDS[check]}
        if check == "connack-omits":
            _expect(fields["property"] in PROPERTY_NAMES, f"{where}: unknown property {fields['property']!r}")
            pairs = fields["connections"]
        elif check == "suback-codes":
            _expect(fields["suback"] in subscriptions, f"{where}: suback is the mark of a subscribe step")
            codes = fields["codes"]
            _expect(isinstance(codes, list) and codes and all(type(c) is int and 0 <= c <= 255 for c in codes),
                    f"{where}: codes is a non-empty list of bytes")
            _expect(len(codes) == subscriptions[fields["suback"]][1], f"{where}: one code per filter")
            pairs = [["", ""]]
        else:
            _expect(fields["rule"] in RULES, f"{where}: rule is one of {list(RULES)}")
            _expect(isinstance(fields["sent"], list) and fields["sent"], f"{where}: sent is a non-empty list")
            pairs = fields["subscribers"]
        _expect(isinstance(pairs, list) and pairs and all(isinstance(p, list) and len(p) == 2 for p in pairs),
                f"{where}: a list of [mark, mark] pairs")
        assertion = Assertion(label, statement, requires, check, fields)
        unknown_marks = sorted(set(assertion.marks) - marks)
        _expect(not unknown_marks, f"{where}: reads marks no step sets: {unknown_marks}")
        assertions[label] = assertion

    previous = dsl.REGISTRY.pop(name, None)
    try:
        scenario = dsl.scenario(name, doc=doc, steps=steps)
    except ValueError as error:
        raise WitnessError(str(error)) from error
    finally:
        dsl.REGISTRY.pop(name, None)
        if previous is not None:
            dsl.REGISTRY[name] = previous
    return Witness(path, name, version, level, scenario, assertions, subscriptions)


# -- evaluation on one raw transcript -----------------------------------------

@dataclass(frozen=True)
class Verdict:
    guard: bool          # the packets judged were reached and decoded
    passed: bool | None  # None when the guard does not hold
    reason: str          # "ok", "rule:<rule>", "consistency", "property-present", or why the guard failed
    observed: str        # one line

    def as_dict(self) -> dict:
        return {"guard": self.guard, "passed": self.passed, "reason": self.reason, "observed": self.observed}


def _records(transcript) -> dict:
    return {record["mark"]: record for record in transcript if "mark" in record}


def _guard_failed(why: str) -> Verdict:
    return Verdict(False, None, why, why)


def _connect_stimulus(records, mark):
    record = records.get(mark)
    if record is None or record.get("op") != "send" or record.get("end"):
        return None
    packet = record.get("packet", {})
    return packet if packet.get("type") == "CONNECT" else None


def evaluate(witness: Witness, assertion: Assertion, transcript) -> Verdict:
    records = _records(transcript)
    if assertion.check == "suback-codes":
        mark = assertion.fields["suback"]
        packet_id, count = witness.subscriptions[mark]
        record = records.get(mark)
        got = record.get("got", []) if record else []
        if not record or record.get("end") != "ok" or len(got) != 1 or got[0].get("type") != "SUBACK" \
                or got[0].get("packet_id") != packet_id or len(got[0].get("codes", [])) != count:
            return _guard_failed(f"{mark}: no decoded SUBACK {packet_id} with {count} codes")
        codes = got[0]["codes"]
        observed = f"{mark}: SUBACK {packet_id} codes {[hex(c) for c in codes]}"
        if codes != assertion.fields["codes"]:
            return Verdict(True, False, "codes",
                           observed + f" | expected {[hex(c) for c in assertion.fields['codes']]}")
        return Verdict(True, True, "ok", observed)
    if assertion.check == "connack-omits":
        seen = []
        for stimulus_mark, mark in assertion.fields["connections"]:
            stimulus = _connect_stimulus(records, stimulus_mark)
            if stimulus is None or stimulus.get("level") != witness.level:
                return _guard_failed(f"{stimulus_mark}: no CONNECT sent at level {witness.level}")
            record = records.get(mark)
            got = record.get("got", []) if record else []
            if not record or record.get("end") != "ok" or len(got) != 1 or got[0].get("type") != "CONNACK" \
                    or got[0].get("reason") != 0:
                return _guard_failed(f"{mark}: no successful decoded CONNACK")
            value = got[0].get("properties", {}).get(assertion.fields["property"])
            seen.append((mark, value))
        present = [f"{mark}={value!r}" for mark, value in seen if value is not None]
        observed = "; ".join(f"{mark}: {assertion.fields['property']} "
                             f"{'absent' if value is None else repr(value)}" for mark, value in seen)
        if present:
            return Verdict(True, False, "property-present", observed)
        return Verdict(True, True, "ok", observed)

    sent = []
    for mark in assertion.fields["sent"]:
        record = records.get(mark)
        packet = record.get("packet", {}) if record else {}
        if not record or record.get("op") != "send" or record.get("end") or packet.get("type") != "PUBLISH":
            return _guard_failed(f"{mark}: no PUBLISH sent")
        sent.append((packet["topic"], packet["payload"]))
    rule = assertion.fields["rule"]
    lines, broken, inconsistent = [], [], []
    for stimulus_mark, mark in assertion.fields["subscribers"]:
        stimulus = _connect_stimulus(records, stimulus_mark)
        if stimulus is None:
            return _guard_failed(f"{stimulus_mark}: no CONNECT sent")
        maximum = stimulus.get("properties", {}).get("topic_alias_maximum")
        record = records.get(mark)
        got = record.get("got", []) if record else []
        publishes = [packet for packet in got if packet.get("type") == "PUBLISH"]
        if not record or record.get("op") != "drain" or record.get("end") != "ok" \
                or any(packet.get("type") == "UNDECODABLE" for packet in got) or len(publishes) != len(sent):
            return _guard_failed(f"{mark}: not {len(sent)} decoded PUBLISH packets "
                                 f"({record.get('end') if record else 'no record'})")
        aliases: dict[int, str] = {}
        expected = list(sent)
        used = []
        for packet in publishes:
            alias = packet.get("properties", {}).get("topic_alias")
            used.append(alias)
            if alias is not None:
                if rule == "none" or (rule == "nonzero" and alias == 0) or \
                        (rule == "within-maximum" and (maximum is None or alias > maximum)):
                    broken.append(f"{mark}: alias {alias} (maximum {maximum})")
            topic = packet.get("topic", "")
            if topic:
                if alias is not None:
                    aliases[alias] = topic
                effective = topic
            else:
                effective = aliases.get(alias) if alias is not None else None
            item = (effective, packet.get("payload"))
            if item in expected:
                expected.remove(item)
            else:
                inconsistent.append(f"{mark}: {item!r} was not sent")
        lines.append(f"{mark}: maximum {maximum}, aliases {used}")
    observed = "; ".join(lines)
    if broken:
        return Verdict(True, False, f"rule:{rule}", observed + " | " + ", ".join(broken))
    if inconsistent:
        return Verdict(True, False, "consistency", observed + " | " + ", ".join(inconsistent))
    return Verdict(True, True, "ok", observed)


def reason(assertion: Assertion) -> str:
    """The reason a failed `assertion` gives: what a kill must show."""
    if assertion.check == "connack-omits":
        return "property-present"
    if assertion.check == "suback-codes":
        return "codes"
    return f"rule:{assertion.fields['rule']}"
