"""Check the product journal with the field limits for each event kind.

Beside the fixed examples, two families of tests read what the broker
actually emits, so that a field or a name the code adds and the closed
v1 schema forgets cannot pass unseen:

* the `ready` event of a real start of the executable, in each serving
  mode that changes its fields, read by the repository's stream checker;
* each closed list of the schema (an enumeration, or the named fields of a
  closed details record) compared both ways with the list the source code
  can emit.

The executable is ``$MQTTIUMD_BINARY``, else ``target/debug/mqttiumd`` or
``target/release/mqttiumd`` under ``$CARGO_TARGET_DIR`` or this workspace.
"""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import unittest

from check_product_event_stream import check_streams
from check_schemas import load_validators

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "contracts/schema/v1/product-event.schema.json"
RUNTIME = ROOT / "crates/mqttiumd/src"


def schema() -> dict:
    return json.loads(SCHEMA.read_text())


def branch_details(kind: str) -> dict:
    """The `details` schema the `allOf` branch of one event kind applies."""
    found = [branch["then"]["properties"]["details"] for branch in schema()["allOf"]
             if branch.get("if", {}).get("properties", {}).get("kind", {}).get("const") == kind]
    assert len(found) == 1, kind
    return found[0]


class OperationalEventDetailsTests(unittest.TestCase):
    def test_each_event_kind_keeps_its_own_field_bounds(self):
        examples = ROOT / "contracts/examples/v1"
        ready = json.loads((examples / "valid/product-ready-limits.json").read_text())["details"]
        names = [f"field{chr(97 + i // 26)}{chr(97 + i % 26)}" for i in range(114)]
        validators = load_validators()
        cases = (
            ("starting", dict.fromkeys(names[:40], 1), "PASS"),
            ("starting", dict.fromkeys(names[:41], 1), "FAIL"),
            # Every named readiness field at once (decision 0077).
            ("ready", ready, "PASS"),
            ("ready", {**ready, "single_owner": 1}, "FAIL"),
            ("ready", {**ready, "qos0_typo": 1}, "FAIL"),
            ("ready", {"qos0_window": 1, "qos0_typo": 1}, "FAIL"),
            ("starting", {"qos0_window": 1}, "FAIL"),
            ("counters", {"counts": dict.fromkeys(names[:113], "1")}, "PASS"),
            ("counters", {"counts": dict.fromkeys(names, "1")}, "FAIL"),
            ("counters", {"counts": {}}, "FAIL"),
            # The two reports of a `log` store (record 0075), as emitted.
            ("log_checkpoint_stalled", {"cause": "image_write_pending", "recovery": "automatic"},
             "PASS"),
            ("log_store_leftovers", {"images": 2, "cleanup": "operator"}, "PASS"),
            ("log_checkpoint_failed", {"cause": "Io", "forced": False}, "PASS"),
            ("log_checkpoint_failed", {"cause": "Io", "forced": False, "refusing_since_ms": 0},
             "PASS"),
            ("log_checkpoint_failed",
             {"cause": "Io", "forced": False, "refusing_since_ms": 30000}, "PASS"),
            ("log_checkpoint_saved", {"forced": False}, "PASS"),
            # A journal file that refuses its lines at `ops`: the warning, the
            # first record written once it takes them again, and the end of a
            # run whose file lacks some.
            ("events_dropped", {"cause": "ENOSPC", "dropped": "1", "sink": "file",
                                "state": "suspended", "step": "append"}, "PASS"),
            ("events_dropped", {"cause": "EMFILE", "dropped": "18446744073709551615",
                                "since_ms": 4294967295, "since_seq": "18446744073709551615",
                                "sink": "file", "state": "resumed", "step": "rotation"}, "PASS"),
            # A limit that refuses messages, and has room again.
            ("stored_messages_refused",
             {"state": "refusing", "limit": "message_bytes", "held": "58720000",
              "allowed": "58720256", "setting": "mqttiumd_stored_messages_limit"}, "PASS"),
            ("stored_messages_refused",
             {"state": "resumed", "limit": "message_bytes", "held": "41000000",
              "allowed": "58720256", "setting": "mqttiumd_stored_messages_limit",
              "refused": "120", "since_ms": 4294967295}, "PASS"),
            ("stopped", {"accepted_commands_certainly_rejected": False, "events_lost": "52",
                         "events_unconfirmed": "3", "writer_released": True}, "PASS"),
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.jsonl"
            for kind, details, expected in cases:
                with self.subTest(kind=kind, fields=len(details), expected=expected):
                    event = {"format": "mqttiumd.product-event", "schema_version": 1,
                             "seq": "1", "kind": kind, "pid": 7, "details": details}
                    path.write_text(json.dumps(event) + "\n")
                    result = check_streams([path], validators=validators)
                    self.assertEqual(result["status"], expected, result.get("failure"))

    def test_the_readiness_record_is_bounded_by_its_names_alone(self):
        """Decision 0077: closed, and no second number to keep in step."""
        ready = schema()["$defs"]["ready_details"]
        self.assertIs(ready["additionalProperties"], False)
        self.assertFalse("maxProperties" in ready, "a closed record is bounded by its named fields")
        example = ROOT / "contracts/examples/v1/valid/product-ready-limits.json"
        self.assertEqual(sorted(json.loads(example.read_text())["details"]), sorted(ready["properties"]),
                         "the limits example carries every named readiness field")



def native_setting(directive: str) -> tuple[int, int]:
    """The `(min, max)` that `settings.rs` accepts for one native setting."""
    text = source(RUNTIME / "settings.rs")
    found = re.search(rf'directive:\s*"{directive}",\s*min:\s*([0-9_]+),\s*max:\s*([0-9_]+),', text)
    assert found, directive
    return int(found.group(1).replace("_", "")), int(found.group(2).replace("_", ""))


class TlsSettingRangeTests(unittest.TestCase):
    """Records 0067 and 0082: every value the native TLS settings accept is
    written in `tls_profile`, and `max_handshakes` / `handshake_ms` in
    `ready`; the closed schema admits each of them and nothing past them."""

    def status(self, kind: str, details: dict) -> str:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.jsonl"
            event = {"format": "mqttiumd.product-event", "schema_version": 1,
                     "seq": "1", "kind": kind, "pid": 7, "details": details}
            path.write_text(json.dumps(event) + "\n")
            return check_streams([path], validators=self.validators)["status"]

    def setUp(self):
        self.validators = load_validators()

    def test_tls_profile_admits_every_legal_setting_and_nothing_past_them(self):
        examples = ROOT / "contracts/examples/v1/valid"
        scaled = json.loads((examples / "product-mtls-profile-scaled.json").read_text())["details"]
        archived = json.loads((examples / "product-mtls-profile.json").read_text())["details"]
        cases = (
            (scaled, {}, "PASS"),
            (archived, {}, "PASS"),
            (scaled, {"max_handshakes": 16, "handshake_ms": 1000, "certificate_bytes": 12288,
                      "chain_certificates": 6}, "PASS"),
            (scaled, {"max_handshakes": 8}, "PASS"),
            (scaled, {"max_handshakes": 1024, "handshake_ms": 30000, "certificate_bytes": 16384,
                      "chain_certificates": 10}, "PASS"),
            (scaled, {"max_handshakes": 7}, "FAIL"),
            (scaled, {"max_handshakes": 1025}, "FAIL"),
            (scaled, {"handshake_ms": 500}, "FAIL"),
            (scaled, {"handshake_ms": 1500}, "FAIL"),
            (scaled, {"handshake_ms": 31000}, "FAIL"),
            (scaled, {"certificate_bytes": 8191}, "FAIL"),
            (scaled, {"certificate_bytes": 16385}, "FAIL"),
            (scaled, {"chain_certificates": 3}, "FAIL"),
            (scaled, {"chain_certificates": 11}, "FAIL"),
            (archived, {"max_handshakes": 512, "handshake_ms": 10000}, "PASS"),
            (archived, {"tls_buffer_bytes": 65536}, "FAIL"),
        )
        for base, change, expected in cases:
            with self.subTest(change=change, expected=expected):
                self.assertEqual(self.status("tls_profile", {**base, **change}), expected)

    def test_ready_admits_the_two_handshake_figures_in_their_ranges(self):
        ready = json.loads((ROOT / "contracts/examples/v1/valid/product-ready-limits.json")
                           .read_text())["details"]
        for change, expected in (
            ({"max_handshakes": 16, "handshake_ms": 4000}, "PASS"),
            ({"max_handshakes": 8, "handshake_ms": 1000}, "PASS"),
            ({"max_handshakes": 1024, "handshake_ms": 30000}, "PASS"),
            ({"max_handshakes": 7}, "FAIL"),
            ({"max_handshakes": 1025}, "FAIL"),
            ({"handshake_ms": 500}, "FAIL"),
            ({"handshake_ms": 31000}, "FAIL"),
        ):
            with self.subTest(change=change, expected=expected):
                self.assertEqual(self.status("ready", {**ready, **change}), expected)

    def test_ready_admits_the_checks_of_one_address_in_their_range(self):
        ready = json.loads((ROOT / "contracts/examples/v1/valid/product-ready-limits.json")
                           .read_text())["details"]
        self.assertEqual(native_setting("mqttiumd_auth_per_source"), (1, 64))
        for checks, expected in ((1, "PASS"), (64, "PASS"), (0, "FAIL"), (65, "FAIL")):
            with self.subTest(checks=checks, expected=expected):
                self.assertEqual(self.status("ready", {**ready, "auth_per_source": checks}), expected)

    def test_the_schema_ranges_are_the_ranges_of_the_settings(self):
        tls = branch_details("tls_profile")["properties"]
        ready = schema()["$defs"]["ready_details"]["properties"]
        for name, directive, scale in (
            ("max_handshakes", "mqttiumd_tls_max_handshakes", 1),
            ("handshake_ms", "mqttiumd_tls_handshake_timeout", 1000),
            ("certificate_bytes", "mqttiumd_tls_certificate_bytes", 1),
            ("chain_certificates", "mqttiumd_tls_chain_certificates", 1),
        ):
            low, high = native_setting(directive)
            for record, properties in (("tls_profile", tls), ("ready", ready)):
                if record == "ready" and name not in ("max_handshakes", "handshake_ms"):
                    continue
                with self.subTest(record=record, field=name):
                    field = properties[name]
                    self.assertEqual((field.get("minimum"), field.get("maximum")),
                                     (low * scale, high * scale))


# --- What the source code can emit -----------------------------------------

STRING = r'"(?:[^"\\]|\\.)*"'


def source(path: Path) -> str:
    return path.read_text()


def runtime_sources() -> list[Path]:
    """The product source files of the runtime crate; test-only files are left out."""
    return sorted(path for path in RUNTIME.rglob("*.rs") if "test" not in path.relative_to(RUNTIME).as_posix())


def returned_names(text: str, *anchors: str) -> set[str]:
    """String literals the match arms of a function return.

    The function is the first one after the successive ``anchors``; its
    body ends at the first line that closes it at its own indentation.
    """
    start = 0
    for anchor in anchors:
        start = text.index(anchor, start)
    indentation = text[text.rindex("\n", 0, start) + 1:start]
    indentation = indentation[:len(indentation) - len(indentation.lstrip())]
    end = text.index(f"\n{indentation}}}\n", start)
    return set(re.findall(r'=>\s*"([^"]+)"', text[start:end]))


def detail_keys(text: str, anchor: str) -> set[str]:
    """Top-level names of the first `"details": {...}` literal after ``anchor``."""
    start = text.index('"details"', text.index(anchor))
    tokens = re.finditer(rf'({STRING})\s*(:)?|[{{}}]', text[text.index("{", start):])
    depth, keys = 0, set()
    for token in tokens:
        if token.group(0) == "{":
            depth += 1
        elif token.group(0) == "}":
            depth -= 1
            if depth == 0:
                return keys
        elif depth == 1 and token.group(2):
            keys.add(json.loads(token.group(1)))
    raise AssertionError(f"unterminated details after {anchor!r}")


def emitted_command_kinds() -> set[str]:
    events = source(RUNTIME / "events.rs")
    names = returned_names(events, "impl CommandKind", "pub const fn name(self)")
    for path in runtime_sources():
        text = source(path)
        names |= set(re.findall(r'"command_kind"\s*:\s*"([A-Za-z0-9]+)"', text))
        # `Sink::submitted` writes the record with the kind that it is given.
        names |= set(re.findall(r'\.submitted\(\s*\w+,\s*"([A-Za-z0-9]+)"', text))
    return names


def emitted_ready_fields() -> set[str]:
    announced = source(RUNTIME / "runtime/start/announce.rs")
    # A literal, and the fields inserted in it after.
    block = announced[announced.index("let mut readiness = json!("):announced.index("fn profile(")]
    return detail_keys(block, "let mut readiness") | set(
        re.findall(r'details\s*\.insert\(\s*"([a-z0-9_]+)"', block))


def closed_lists() -> dict[str, tuple[set[str], set[str], set[str]]]:
    """Each closed list of the schema: (emitted by the code, admitted, kept unemitted).

    The last set names what the schema still admits and the code no longer
    emits: historical producers wrote it, and a stream checker must keep
    reading their streams. It is pinned so that a new one is reported, not
    removed silently.
    """
    document = schema()
    ready = document["$defs"]["ready_details"]["properties"]
    store = source(ROOT / "crates/mqttiumd-store-api/src/lib.rs")
    stored_memory = source(RUNTIME / "stored_memory.rs")
    recovered = source(RUNTIME / "runtime/start/recovery.rs")
    announced = source(RUNTIME / "runtime/start/announce.rs")
    will = {"will", "will_qos", "will_retain", "will_delay_interval", "will_message_expiry",
            "max_will_intents", "max_will_bytes", "max_will_receipt_bytes"}
    return {
        "command_kind": (emitted_command_kinds(), set(document["properties"]["command_kind"]["enum"]),
                         {"WillPublication"}),
        "cause": (returned_names(store, "impl ReadError", "pub const fn code"),
                  set(document["properties"]["cause"]["enum"]), set()),
        "phase": (returned_names(store, "impl ReadPhase", "pub const fn code"),
                  set(document["properties"]["phase"]["enum"]), set()),
        "ready.storage_mode": (returned_names(stored_memory, "impl StorageMode", "pub const fn mode_name"),
                               set(ready["storage_mode"]["enum"]), set()),
        "ready.durability_guarantee": (
            returned_names(stored_memory, "impl StorageMode", "pub const fn durability_guarantee"),
            set(ready["durability_guarantee"]["enum"]),
            # What the mode `durable` had before it kept a log beside its file.
            {"per_commit_fsync_wal_full"}),
        # The Will capabilities moved to their own event (`will_capabilities`),
        # the part of the retained messages to `stored_messages_limit`.
        "ready.details": (emitted_ready_fields(), set(ready), will | {"retained_bytes"}),
        "receipt_policy.details": (detail_keys(recovered, 'events.emit("receipt_policy"'),
                                   set(document["$defs"]["receipt_policy_details"]["properties"]), set()),
        "tls_profile.details": (detail_keys(announced, '"tls_profile",'),
                                set(branch_details("tls_profile")["properties"]), set()),
    }


class EmittedNamesTests(unittest.TestCase):
    def test_the_source_lists_are_read(self):
        lists = closed_lists()
        self.assertIn("Resolve", lists["command_kind"][0])
        self.assertIn("ReceiptCollection", lists["command_kind"][0])
        self.assertGreaterEqual(len(lists["ready.details"][0]), 50)
        self.assertIn("single_owner", lists["ready.details"][0])

    def test_every_emitted_name_is_admitted_by_the_schema(self):
        for name, (emitted, admitted, _) in closed_lists().items():
            with self.subTest(list=name):
                self.assertEqual(sorted(emitted - admitted), [], "emitted, not admitted by the schema")

    def test_every_literal_closed_record_names_admitted_fields(self):
        """Each closed `details` record of one event kind, against each literal emission of it."""
        checked = 0
        for branch in schema()["allOf"]:
            condition = branch.get("if", {}).get("properties", {})
            details = branch.get("then", {}).get("properties", {}).get("details", {})
            if set(condition) != {"kind"} or "const" not in condition["kind"] \
                    or details.get("additionalProperties") is not False:
                continue
            kind = condition["kind"]["const"]
            for path in runtime_sources():
                text = source(path)
                for emission in re.finditer(rf'\.emit(?:_with)?\(\s*"{kind}",\s*(?:\|\|\s*)?json!\(', text):
                    checked += 1
                    with self.subTest(kind=kind, file=path.name):
                        fields = detail_keys(text[emission.start():], f'"{kind}"')
                        self.assertEqual(sorted(fields - set(details["properties"])), [])
        self.assertGreaterEqual(checked, 5)

    def test_a_name_the_code_no_longer_emits_is_reported(self):
        for name, (emitted, admitted, kept) in closed_lists().items():
            with self.subTest(list=name):
                self.assertEqual(sorted(admitted - emitted), sorted(kept),
                                 "admitted, not emitted: report it, do not remove it")


# --- A real start of the executable ----------------------------------------

def binary() -> Path | None:
    named = os.environ.get("MQTTIUMD_BINARY")
    if named:
        return Path(named)
    targets = [Path(os.environ["CARGO_TARGET_DIR"])] if os.environ.get("CARGO_TARGET_DIR") else []
    targets.append(ROOT / "target")
    for target in targets:
        for profile in ("debug", "release"):
            path = target / profile / "mqttiumd"
            if path.is_file():
                return path
    return None


# Each serving mode changes a field of `ready`.
MODES = {
    "volatile": ["--storage-mode", "volatile"],
    "volatile-snapshots": ["--storage-mode", "volatile", "--snapshot-interval", "5"],
    "log": ["--storage-mode", "log"],
    "durable": ["--storage-mode", "durable"],
    "single-owner": ["--storage-mode", "volatile", "--io-threads", "0"],
    "threaded": ["--storage-mode", "volatile", "--io-threads", "2"],
    "many-connections": ["--storage-mode", "volatile", "--max-connections", "5000"],
}

THREADED_MODES = {"threaded"}


def complete_records(text: str) -> list[str]:
    """The records of a journal a live broker is writing: the lines that end
    with a newline. A trailing fragment is not yet a record."""
    return text[:text.rfind("\n") + 1].splitlines()


def started_events(executable: Path, directory: Path, extra: list[str],
                   also: str | None = None) -> Path:
    """Start the broker until it is ready (and has written an `also` event),
    stop it, return its event stream."""
    events = directory / "events.jsonl"
    child = subprocess.Popen(
        [str(executable), "--db", str(directory / "store.sqlite"), "--listen", "127.0.0.1:0",
         "--events", str(events), *extra],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        line = child.stdout.readline()
        if not line.startswith("mqttiumd ready "):
            child.kill()
            raise AssertionError(f"not ready: {line!r} {child.stderr.read()[:2000]!r}")
        deadline = time.monotonic() + 10
        wanted = {"ready"} | ({also} if also else set())
        while not wanted <= {json.loads(record).get("kind")
                             for record in complete_records(events.read_text()) if record.strip()}:
            if time.monotonic() > deadline:
                raise AssertionError("no ready event")
            time.sleep(0.05)
    finally:
        child.kill()
        child.wait()
        child.stdout.close()
        child.stderr.close()
    # Keep only complete records: the broker was killed.
    text = events.read_text()
    events.write_text(text[:text.rindex("\n") + 1])
    return events


class LiveReadyEventTests(unittest.TestCase):
    def test_the_ready_event_of_each_serving_mode_satisfies_the_schema(self):
        executable = binary()
        self.assertIsNotNone(executable, "build the broker (cargo build -p mqttiumd) or set MQTTIUMD_BINARY")
        validators = load_validators()
        for mode, extra in MODES.items():
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as directory:
                events = started_events(executable, Path(directory), extra)
                ready = [json.loads(line) for line in events.read_text().splitlines()
                         if json.loads(line).get("kind") == "ready"]
                self.assertEqual(len(ready), 1)
                self.assertEqual(ready[0]["details"]["single_owner"], mode not in THREADED_MODES)
                result = check_streams([events], validators=validators)
                self.assertEqual(result["status"], "PASS", (result.get("failure"), sorted(ready[0]["details"])))


    def test_the_ready_event_of_a_tls_listener_reports_its_handshake_bound(self):
        """Records 0067 and 0082: with values other than the defaults, `ready`
        reports the handshake count and bound, `tls_profile` the settings, and
        each line satisfies the schema."""
        executable = binary()
        self.assertIsNotNone(executable, "build the broker (cargo build -p mqttiumd) or set MQTTIUMD_BINARY")
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            pki = directory / "pki"
            subprocess.run(["python3", str(ROOT / "tests/pki/demo-pki.py"), str(pki)], check=True,
                           stdout=subprocess.DEVNULL)
            conf = directory / "bounds.conf"
            conf.write_text("allow_anonymous false\nmqttiumd_connect_timeout 10\n"
                            "mqttiumd_tls_max_handshakes 16\nmqttiumd_tls_handshake_timeout 4\n"
                            "mqttiumd_tls_certificate_bytes 12288\nmqttiumd_tls_chain_certificates 6\n")
            events = started_events(executable, directory, [
                "-c", str(conf), "--storage-mode", "volatile",
                "--tls-cert", str(pki / "server.crt"), "--tls-key", str(pki / "server.key"),
                "--client-ca", str(pki / "ca.crt"), "--identities", str(pki / "identities.json")],
                also="tls_profile")
            records = [json.loads(line) for line in events.read_text().splitlines()]
            ready = [r["details"] for r in records if r.get("kind") == "ready"]
            self.assertEqual(len(ready), 1)
            self.assertEqual((ready[0].get("max_handshakes"), ready[0].get("handshake_ms")), (16, 4000))
            profile = [r["details"] for r in records if r.get("kind") == "tls_profile"]
            self.assertEqual([(p["max_handshakes"], p["handshake_ms"], p["certificate_bytes"],
                               p["chain_certificates"]) for p in profile], [(16, 4000, 12288, 6)])
            result = check_streams([events], validators=load_validators())
            self.assertEqual(result["status"], "PASS", result.get("failure"))


class LiveLogStoreEventTests(unittest.TestCase):
    def test_a_log_store_reports_once_the_files_it_keeps_beside_its_database(self):
        """A file beside the database that looks like an image an earlier
        binary left is kept and counted once, never removed (record 0075)."""
        import sqlite3
        executable = binary()
        self.assertIsNotNone(executable, "build the broker (cargo build -p mqttiumd) or set MQTTIUMD_BINARY")
        with tempfile.TemporaryDirectory() as directory:
            backup = Path(directory) / "store.sqlite.snapshot.41.7.tmp"
            connection = sqlite3.connect(backup)
            connection.execute("create table kept (x)")
            connection.commit()
            connection.close()
            content = backup.read_bytes()
            events = started_events(executable, Path(directory), ["--storage-mode", "log"],
                                    also="log_store_leftovers")
            records = [json.loads(line) for line in events.read_text().splitlines()]
            reports = [r for r in records if r.get("kind") == "log_store_leftovers"]
            self.assertEqual([r["details"] for r in reports], [{"images": 1, "cleanup": "operator"}])
            self.assertEqual(backup.read_bytes(), content, "kept")
            result = check_streams([events], validators=load_validators())
            self.assertEqual(result["status"], "PASS", result.get("failure"))



class RecordTimeTests(unittest.TestCase):
    """The `time` of a record is a real UTC instant of the calendar."""

    def test_the_time_pattern_admits_the_days_of_the_calendar_alone(self):
        import datetime
        pattern = re.compile(schema()["properties"]["time"]["pattern"])
        for year in [*range(1970, 2110), 2200, 2300, 2400, 9999]:
            for month in range(1, 13):
                for day in (1, 28, 29, 30, 31, 32):
                    try:
                        datetime.date(year, month, day)
                        real = True
                    except ValueError:
                        real = False
                    text = f"{year:04d}-{month:02d}-{day:02d}T23:59:59.999999Z"
                    self.assertEqual(bool(pattern.match(text)), real, text)

    def test_the_stream_checker_refuses_a_day_the_calendar_lacks(self):
        validators = load_validators()
        with tempfile.TemporaryDirectory() as directory:
            events = Path(directory) / "events.jsonl"
            for time_, status in [("2024-02-29T12:00:00.000000Z", "PASS"),
                                  ("2026-02-31T12:00:00.000000Z", "FAIL"),
                                  ("2100-02-29T12:00:00.000000Z", "FAIL")]:
                record = {"format": "mqttiumd.product-event", "schema_version": 1, "seq": "1",
                          "kind": "starting", "pid": 7, "time": time_}
                events.write_text(json.dumps(record) + "\n")
                result = check_streams([events], validators=validators)
                self.assertEqual(result["status"], status, (time_, result.get("failure")))
                if status == "FAIL":
                    self.assertEqual(result["failure"]["code"], "product_event_schema_mismatch")
                    self.assertEqual(result["failure"]["pointer"], "/time")


if __name__ == "__main__":
    unittest.main()
