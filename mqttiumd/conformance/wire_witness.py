"""Wire witnesses of the conformance gate: a strict TOML subset compiled into
the compatibility bench's own steps.

A witness file (`conformance/witnesses/<area>-<what>-vN.toml`) holds:

- `scenario`: the scenario name, `area/what-vN` as `tests/compat/dsl.py`
  checks it (an area of `dsl.AREAS`, `-v4` or `-v5`); `doc`: one paragraph;
- `[[step]]` tables, played in order, each with `do` one of:
  - `connect`: `conn`, `client_id`, optional `properties` (MQTT 5 only,
    names of `mqttwire.PROPERTIES`, a number or a UTF-8 string), `clean` (default true), `stimulus` (a
    mark on the recorded CONNECT) and `mark` (on the CONNACK read);
  - `subscribe`: `conn`, `packet_id`, `filters` as `[topic, options byte]`
    pairs (a topic may be `{ fill = "f", length = N }`, N copies of one
    character, for a filter longer than a profile), `mark` (on the SUBACK
    read);
  - `publish`: `conn`, `topic`, `payload`, `qos` 0 (followed by a
    PINGREQ/PINGRESP fence), 1 (with `packet_id`, read up to its PUBACK) or
    2 (with `packet_id`: the PUBREC is read, then PUBREL sent and PUBCOMP
    read), `retain` (default false), `stimulus` (a mark on the recorded
    PUBLISH) and `mark` (on the PINGRESP, PUBACK or PUBREC read). With
    `count`, at QoS 1 and without `packet_id` or `stimulus`: `count`
    publications of `topic/1` to `topic/<count>`, sent `WINDOW` at a time
    (identifiers 1 to `WINDOW`), each window's PUBACKs read before the next
    is sent, and `mark` on the last read;
  - `refuse`: `conn`, `bytes` (hex of what the client writes, a packet the
    broker refuses), `mark` (on the read until the broker closes the
    connection);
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
- `fits-within`: `connect` (the stimulus mark of a CONNECT whose Maximum
  Packet Size is `limit`), `limit`, `property` (`reason_string` or
  `user_property`) and `packets` as `[mark, packet type]` pairs, or
  `[mark, packet type, reason code]` for a packet that must carry that
  reason. Guard: the CONNECT announced exactly `limit`, and each record
  holds one decoded packet of that type, of that reason when one is given
  (for a `refuse` record, the packet before the close). Check:
  no packet both carries the property and takes more than `limit` bytes on
  the wire (reason `property-beyond-limit`), and none takes more than
  `limit` bytes at all (reason `oversize`).
- `within-maximum-packet-size`: `cases` as `[connect mark, limit, record mark,
  mode]` entries, where `connect mark` is the stimulus of a CONNECT whose
  Maximum Packet Size is `limit`, `record mark` is a read on that connection,
  and `mode` is `"packet"` (one or more decoded packets must be received) or
  `"may-close"` (the broker may close without answering, close after a fitting
  packet, or answer with fitting packet(s) within `limit`). Any packet over
  `limit` bytes fails the check (reason `packet-beyond-limit`), whether or not
  the connection closed afterwards.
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
    "publish": ({"do", "conn", "topic", "payload", "qos"}, {"packet_id", "retain", "count", "stimulus", "mark"}),
    "drain": ({"do", "conn", "count"}, {"mark"}),
    "refuse": ({"do", "conn", "bytes"}, {"mark"}),
}
CHECK_FIELDS = {
    "connack-omits": {"property", "connections"},
    "outbound-aliases": {"rule", "sent", "subscribers"},
    "suback-codes": {"suback", "codes"},
    "fits-within": {"connect", "limit", "property", "packets"},
    "within-maximum-packet-size": {"cases"},
}
ASSERTION_FIELDS = {"name", "statement", "requires", "check"}
RULES = ("none", "nonzero", "within-maximum")
TOP_FIELDS = {"scenario", "doc", "step", "assertion"}
# The QoS 1 PUBLISH packets a counted `publish` step leaves unacknowledged
# at once: the Receive Maximum this broker announces.
WINDOW = 8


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
        if self.check == "within-maximum-packet-size":
            return [m for case in self.fields["cases"] for m in (case[0], case[2])]
        if self.check == "fits-within":
            return [self.fields["connect"]] + [pair[0] for pair in self.fields["packets"]]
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
        if kind == "utf8":
            _text(item, f"{where}: property {name}")
            continue
        _expect(kind in ("byte", "u16", "u32", "varint"), f"{where}: property {name} is not a number or a string")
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
        elif action == "refuse":
            try:
                data = bytes.fromhex(_text(step["bytes"], f"{where}: bytes"))
            except ValueError as error:
                raise WitnessError(f"{where}: bytes is hex: {error}") from error
            steps += [dsl.send(conn, data), dsl.until_close(conn)]
        elif action == "publish":
            qos = _int(step["qos"], f"{where}: qos", 0, 2)
            topic = _text(step["topic"], f"{where}: topic")
            payload = step["payload"]
            _expect(isinstance(payload, str), f"{where}: payload is a string")
            retain = step.get("retain", False)
            _expect(type(retain) is bool, f"{where}: retain is true or false")
            if "count" in step:
                _expect(qos == 1 and not {"packet_id", "stimulus"} & set(step),
                        f"{where}: a counted PUBLISH is QoS 1, without packet_id or stimulus")
                count = _int(step["count"], f"{where}: count", 1, 10_000)
                for index in range(count):
                    steps.append(dsl.send(conn, wire.publish(f"{topic}/{index + 1}", payload.encode(), qos=1,
                                                             retain=retain, packet_id=index % WINDOW + 1,
                                                             level=level)))
                    if index % WINDOW == WINDOW - 1 or index == count - 1:
                        steps.append(dsl.recv(conn, index % WINDOW + 1))
            elif qos == 0:
                _expect("packet_id" not in step, f"{where}: a QoS 0 PUBLISH has no packet_id")
                steps.append(dsl.send(conn, wire.publish(topic, payload.encode(), retain=retain, level=level)))
                if "stimulus" in step:
                    steps.append(new_mark(step["stimulus"], where))
                steps += [dsl.send(conn, wire.pingreq()), dsl.recv(conn)]
            else:
                _expect("packet_id" in step, f"{where}: a QoS {qos} PUBLISH has a packet_id")
                packet_id = _int(step["packet_id"], f"{where}: packet_id", 1, 0xFFFF)
                steps.append(dsl.send(conn, wire.publish(topic, payload.encode(), qos=qos, retain=retain,
                                                         packet_id=packet_id, level=level)))
                if "stimulus" in step:
                    steps.append(new_mark(step["stimulus"], where))
                steps.append(dsl.recv(conn))
                if qos == 2:
                    if "mark" in step:
                        steps.append(new_mark(step["mark"], where))
                    steps += [dsl.send(conn, wire.pubrel(packet_id, level=level)), dsl.recv(conn)]
                    continue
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
        elif check == "fits-within":
            _expect(fields["property"] in ("reason_string", "user_property"),
                    f"{where}: property is reason_string or user_property")
            _int(fields["limit"], f"{where}: limit", 1, 268_435_460)
            packets = fields["packets"]
            _expect(isinstance(packets, list) and packets and all(
                isinstance(p, list) and len(p) in (2, 3) and p[1] in wire.TYPE_NAMES.values()
                and all(type(code) is int and 0 <= code <= 255 for code in p[2:]) for p in packets),
                f"{where}: packets is a list of [mark, packet type] or [mark, packet type, reason code]")
            pairs = [[fields["connect"], fields["connect"]]]
        elif check == "within-maximum-packet-size":
            cases = fields["cases"]
            _expect(isinstance(cases, list) and cases, f"{where}: cases is a non-empty list")
            for case in cases:
                _expect(isinstance(case, list) and len(case) == 4,
                        f"{where}: each case is [connect mark, limit, record mark, mode]")
                _text(case[0], f"{where}: connect mark")
                _int(case[1], f"{where}: limit", 1, 268_435_460)
                _text(case[2], f"{where}: record mark")
                _expect(case[3] in ("packet", "may-close"),
                        f"{where}: mode is 'packet' or 'may-close'")
            pairs = [[case[0], case[2]] for case in cases]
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
    if assertion.check == "within-maximum-packet-size":
        lines, beyond = [], []
        for connect_mark, limit, mark, mode in assertion.fields["cases"]:
            stimulus = _connect_stimulus(records, connect_mark)
            if stimulus is None or stimulus.get("level") != witness.level \
                    or stimulus.get("properties", {}).get("maximum_packet_size") != limit:
                return _guard_failed(f"{connect_mark}: no CONNECT announcing {limit} bytes")
            record = records.get(mark)
            got = record.get("got", []) if record else []
            summary = (f"{mark}: {record.get('end') if record else 'no record'} "
                       f"{[(p.get('type'), p.get('wire_bytes')) for p in got]} (limit {limit})")
            lines.append(summary)
            if any(p.get("wire_bytes", 0) > limit for p in got):
                # Seen whether or not the connection was closed afterwards.
                beyond.append(summary)
                continue
            if any(p.get("type") == "UNDECODABLE" for p in got):
                return _guard_failed(f"{mark}: undecodable packet")
            end = record.get("end") if record else None
            closed = end in ("eof", "reset")
            if mode == "packet":
                if not record or not (end == "ok" or (record.get("op") == "until_close" and closed)) or not got:
                    return _guard_failed(f"{mark}: no decoded packet ({end if record else 'no record'})")
            else:
                if not record or not (closed or (end == "ok" and got)):
                    return _guard_failed(f"{mark}: neither closed nor answered ({end if record else 'no record'})")
        observed = "; ".join(lines)
        if beyond:
            return Verdict(True, False, "packet-beyond-limit", observed)
        return Verdict(True, True, "ok", observed)
    if assertion.check == "fits-within":
        limit, name = assertion.fields["limit"], assertion.fields["property"]
        stimulus = _connect_stimulus(records, assertion.fields["connect"])
        if stimulus is None or stimulus.get("level") != witness.level \
                or stimulus.get("properties", {}).get("maximum_packet_size") != limit:
            return _guard_failed(f"{assertion.fields['connect']}: no CONNECT announcing {limit} bytes")
        lines, beyond, oversize = [], [], []
        for mark, kind, *reason in assertion.fields["packets"]:
            record = records.get(mark)
            got = record.get("got", []) if record else []
            closed = record is not None and record.get("op") == "until_close" and record.get("end") in ("eof", "reset")
            if not record or not (record.get("end") == "ok" or closed) or len(got) != 1 \
                    or got[0].get("type") != kind or (reason and got[0].get("reason") != reason[0]):
                return _guard_failed(f"{mark}: not one decoded {kind}"
                                     f"{f' of reason {reason[0]:#04x}' if reason else ''}"
                                     f" ({record.get('end') if record else 'no record'})")
            packet = got[0]
            size, has = packet["wire_bytes"], name in packet.get("properties", {})
            lines.append(f"{mark}: {kind} {size} bytes{' with ' + name if has else ''}")
            if has and size > limit:
                beyond.append(mark)
            elif size > limit:
                oversize.append(mark)
        observed = "; ".join(lines) + f" (limit {limit})"
        if beyond:
            return Verdict(True, False, "property-beyond-limit", observed)
        if oversize:
            return Verdict(True, False, "oversize", observed)
        return Verdict(True, True, "ok", observed)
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
    if assertion.check == "fits-within":
        return "property-beyond-limit"
    if assertion.check == "within-maximum-packet-size":
        return "packet-beyond-limit"
    return f"rule:{assertion.fields['rule']}"
