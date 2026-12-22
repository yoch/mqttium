"""Selftests of the conformance gate: the loader, the checks, the runner's
verdicts and the checker refuse what they claim to refuse. No broker; the
review digests need the tokeniser of the lab crate, built once from mqttiumd/:

    cargo build --locked -p mqttiumd-lab --example review_tokens

    python3 -m unittest discover -s mqttiumd/conformance -p "test_*.py"
"""
from __future__ import annotations

import copy
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import check  # noqa: E402
import run  # noqa: E402
import wire_witness  # noqa: E402

WITNESS = HERE / "witnesses" / "properties-outgoing-information-and-aliases-v5.toml"

GOOD = """
scenario = "properties/gate-selftest-v5"
doc = "A selftest witness."

[[step]]
do = "connect"
conn = "s"
client_id = "c"
properties = { topic_alias_maximum = 1 }
stimulus = "connect-s"
mark = "connack-s"

[[step]]
do = "subscribe"
conn = "s"
packet_id = 1
filters = [["t", 1]]

[[step]]
do = "connect"
conn = "p"
client_id = "p"

[[step]]
do = "publish"
conn = "p"
topic = "t"
payload = "a"
qos = 0
stimulus = "sent-a"

[[step]]
do = "drain"
conn = "s"
count = 1
mark = "got-s"

[[assertion]]
name = "within"
statement = "MQTT-3.3.2-11"
requires = "One line."
check = "outbound-aliases"
rule = "within-maximum"
sent = ["sent-a"]
subscribers = [["connect-s", "got-s"]]
"""


def write(directory: Path, text: str) -> Path:
    path = directory / "w.toml"
    path.write_text(text)
    return path


class Loader(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())

    def refused(self, text: str, message: str):
        with self.assertRaises(wire_witness.WitnessError) as caught:
            wire_witness.load(write(self.dir, text))
        self.assertIn(message, str(caught.exception))

    def test_the_repository_witness_and_a_minimal_one_load(self):
        witness = wire_witness.load(WITNESS)
        self.assertEqual(witness.version, "5.0")
        self.assertEqual(sorted(witness.assertions), ["alias-never-zero", "alias-within-maximum",
                                                      "no-alias-without-maximum", "no-response-information"])
        wire_witness.load(write(self.dir, GOOD))

    def test_refusals(self):
        cases = [
            (GOOD.replace('doc = "A selftest witness."', 'doc = "x"\nextra = 1'), "unknown field(s) ['extra']"),
            (GOOD.replace('do = "drain"', 'do = "sleep"'), "unknown action 'sleep'"),
            (GOOD.replace("count = 1\n", "count = 1\ntimeout = 3\n"), "unknown field(s) ['timeout'] for drain"),
            (GOOD.replace('mark = "got-s"', 'mark = "connack-s"'), "mark 'connack-s' is used twice"),
            (GOOD.replace("topic_alias_maximum = 1", "topic_alias_max = 1"), "unknown property 'topic_alias_max'"),
            (GOOD.replace("properties-v5", "x").replace("gate-selftest-v5", "gate-selftest-v4"),
             "properties exist at protocol level 5 only"),
            (GOOD.replace('scenario = "properties/', 'scenario = "conformance/'), "unknown area"),
            (GOOD.replace('rule = "within-maximum"', 'rule = "below"'), "rule is one of"),
            (GOOD.replace('check = "outbound-aliases"', 'check = "anything"'), "unknown check 'anything'"),
            (GOOD.replace('sent = ["sent-a"]', 'sent = ["sent-b"]'), "reads marks no step sets: ['sent-b']"),
            (GOOD.replace('filters = [["t", 1]]', 'filters = [["t", 300]]'), "options byte"),
            (GOOD.replace('conn = "p"\ntopic', 'conn = "q"\ntopic'), "q is used before its connect step"),
            ("scenario = [", "not readable TOML"),
        ]
        for text, message in cases:
            with self.subTest(message=message):
                self.refused(text, message)

    def test_an_unknown_statement_is_refused(self):
        with self.assertRaises(wire_witness.WitnessError):
            wire_witness.load(write(self.dir, GOOD), {"5.0": ["MQTT-1.0.0-1"]})


def transcript(alias_packets, maximum=1, sent=(("t", "a"),), connack=None, end="ok"):
    props = {} if maximum is None else {"topic_alias_maximum": maximum}
    records = [
        {"conn": "s", "op": "send", "packet": {"type": "CONNECT", "level": 5, "properties": props},
         "mark": "connect-s"},
        {"conn": "s", "op": "recv", "got": [connack or {"type": "CONNACK", "reason": 0}], "end": "ok",
         "mark": "connack-s"},
    ]
    for index, (topic, payload) in enumerate(sent):
        records.append({"conn": "p", "op": "send", "packet": {"type": "PUBLISH", "topic": topic,
                                                             "payload": payload}, "mark": f"sent-{index}"})
    records.append({"conn": "s", "op": "drain", "got": alias_packets, "end": end, "mark": "got-s"})
    return records


def publish(topic, payload, alias=None):
    packet = {"type": "PUBLISH", "topic": topic, "payload": payload, "qos": 0}
    if alias is not None:
        packet["properties"] = {"topic_alias": alias}
    return packet


class Checks(unittest.TestCase):
    def witness(self, rule):
        text = GOOD.replace('rule = "within-maximum"', f'rule = "{rule}"').replace('"sent-a"', '"sent-0"')
        return wire_witness.load(write(Path(tempfile.mkdtemp()), text))

    def verdict(self, rule, packets, **kw):
        witness = self.witness(rule)
        return wire_witness.evaluate(witness, witness.assertions["within"], transcript(packets, **kw))

    def test_aliases(self):
        self.assertEqual(self.verdict("within-maximum", [publish("t", "a")]).reason, "ok")
        self.assertEqual(self.verdict("within-maximum", [publish("t", "a", 1)]).reason, "ok")
        self.assertEqual(self.verdict("within-maximum", [publish("t", "a", 2)]).reason, "rule:within-maximum")
        self.assertEqual(self.verdict("nonzero", [publish("t", "a", 0)]).reason, "rule:nonzero")
        self.assertEqual(self.verdict("none", [publish("t", "a", 1)], maximum=None).reason, "rule:none")
        self.assertEqual(self.verdict("none", [publish("t", "a")], maximum=0).reason, "ok")
        # An alias without a topic that nothing bound, or a wrong payload.
        self.assertEqual(self.verdict("within-maximum", [publish("", "a", 1)]).reason, "consistency")
        self.assertEqual(self.verdict("within-maximum", [publish("t", "b")]).reason, "consistency")

    def test_a_guard_not_reached_grades_nothing(self):
        for packets, kw in (([], {}), ([publish("t", "a")], {"end": "idle"}),
                            ([{"type": "UNDECODABLE"}], {})):
            verdict = self.verdict("within-maximum", packets, **kw)
            self.assertFalse(verdict.guard)
            self.assertIsNone(verdict.passed)

    def test_connack_omits(self):
        witness = wire_witness.load(WITNESS)
        assertion = witness.assertions["no-response-information"]
        base = []
        for name in ("absent", "zero", "one", "two"):
            base += [{"op": "send", "packet": {"type": "CONNECT", "level": 5}, "mark": f"connect-{name}"},
                     {"op": "recv", "got": [{"type": "CONNACK", "reason": 0}], "end": "ok",
                      "mark": f"connack-{name}"}]
        self.assertEqual(wire_witness.evaluate(witness, assertion, base).reason, "ok")
        bad = copy.deepcopy(base)
        bad[3]["got"][0]["properties"] = {"response_information": "r"}
        self.assertEqual(wire_witness.evaluate(witness, assertion, bad).reason, "property-present")
        refused = copy.deepcopy(base)
        refused[1]["got"][0]["reason"] = 0x87
        self.assertFalse(wire_witness.evaluate(witness, assertion, refused).guard)

    def test_within_maximum_packet_size(self):
        witness = wire_witness.load(HERE / "witnesses" / "properties-diagnostics-within-maximum-packet-size-v5.toml")
        assertion = witness.assertions["closed-without-oversized-connack"]
        self.assertEqual(wire_witness.reason(assertion), "packet-beyond-limit")
        base = [
            {"op": "send", "packet": {"type": "CONNECT", "level": 5, "properties": {"maximum_packet_size": 23}},
             "mark": "connect-23"},
            {"op": "recv", "got": [], "end": "eof", "mark": "closed-23"},
            {"op": "send", "packet": {"type": "CONNECT", "level": 5, "properties": {"maximum_packet_size": 24}},
             "mark": "connect"},
            {"op": "recv", "got": [{"type": "CONNACK", "wire_bytes": 24}], "end": "ok", "mark": "connack"},
            {"op": "recv", "got": [{"type": "SUBACK", "wire_bytes": 6}], "end": "ok", "mark": "suback-one"},
            {"op": "recv", "got": [{"type": "SUBACK", "wire_bytes": 24}], "end": "ok", "mark": "suback-nineteen"},
            {"op": "recv", "got": [{"type": "PUBACK", "wire_bytes": 5}], "end": "ok", "mark": "puback"},
            {"op": "recv", "got": [{"type": "PUBREC", "wire_bytes": 5}], "end": "ok", "mark": "pubrec"},
            {"op": "recv", "got": [{"type": "SUBACK", "wire_bytes": 6}], "end": "ok", "mark": "suback-refused"},
            {"op": "until_close", "got": [{"type": "DISCONNECT", "wire_bytes": 4}], "end": "eof", "mark": "disconnect"},
            {"op": "send", "packet": {"type": "CONNECT", "level": 5, "properties": {"maximum_packet_size": 24}},
             "mark": "connect-decoded"},
            {"op": "recv", "got": [{"type": "CONNACK", "wire_bytes": 24}], "end": "ok", "mark": "connack-decoded"},
            {"op": "until_close", "got": [{"type": "DISCONNECT", "wire_bytes": 4}], "end": "eof",
             "mark": "disconnect-decoded"},
            {"op": "send", "packet": {"type": "CONNECT", "level": 5, "properties": {"maximum_packet_size": 24}},
             "mark": "connect-refused"},
            {"op": "recv", "got": [{"type": "CONNACK", "wire_bytes": 5}], "end": "ok", "mark": "connack-refused"},
            {"op": "send", "packet": {"type": "CONNECT", "level": 5, "properties": {"maximum_packet_size": 24}},
             "mark": "connect-over"},
            {"op": "recv", "got": [{"type": "CONNACK", "wire_bytes": 24}], "end": "ok", "mark": "connack-over"},
            {"op": "until_close", "got": [], "end": "eof", "mark": "suback-over"},
        ]
        # Silent close on 23-byte CONNECT and 25-byte SUBACK both pass.
        self.assertEqual(wire_witness.evaluate(witness, assertion, base).reason, "ok")
        # A legal shorter CONNACK (e.g., 16 bytes) within the 23-byte cap passes too.
        short_connack = copy.deepcopy(base)
        short_connack[1] = {"op": "recv", "got": [{"type": "CONNACK", "wire_bytes": 16}], "end": "ok",
                            "mark": "closed-23"}
        self.assertEqual(wire_witness.evaluate(witness, assertion, short_connack).reason, "ok")
        # An oversized CONNACK (24 bytes > 23) fails with packet-beyond-limit.
        over_connack = copy.deepcopy(base)
        over_connack[1] = {"op": "recv", "got": [{"type": "CONNACK", "wire_bytes": 24}], "end": "ok",
                           "mark": "closed-23"}
        self.assertEqual(wire_witness.evaluate(witness, assertion, over_connack).reason, "packet-beyond-limit")
        # Respecting CONNECT but emitting an oversized SUBACK on an established connection also fails.
        over_suback = copy.deepcopy(base)
        over_suback[-1] = {"op": "until_close", "got": [{"type": "SUBACK", "wire_bytes": 25}], "end": "still-open",
                           "mark": "suback-over"}
        self.assertEqual(wire_witness.evaluate(witness, assertion, over_suback).reason, "packet-beyond-limit")
        # Timing out without closing or answering is guard-not-reached, not a pass.
        timeout = copy.deepcopy(base)
        timeout[-1] = {"op": "until_close", "got": [], "end": "still-open", "mark": "suback-over"}
        self.assertFalse(wire_witness.evaluate(witness, assertion, timeout).guard)


NATIVE = "owner::tests::a_test"


def output(status, panic=""):
    text = f"running 1 test\ntest {NATIVE} ... {status}\n"
    if panic:
        text += f"thread '{NATIVE}' panicked at src/owner/tests.rs:1:1:\n{panic}\n"
    return text


class Verdicts(unittest.TestCase):
    def test_native(self):
        v = run.native_verdict
        self.assertEqual(v(output("ok"), 0, "a_test", "x")["result"], "passed")
        self.assertEqual(v(output("FAILED", "conformance-assert: x (dup true)"), 101, "a_test", "x")["result"],
                         "failed-at-assertion")
        self.assertEqual(
            v(output("FAILED", "assertion `left == right` failed: conformance-assert: x\n  left: 1\n right: 2"), 101, "a_test", "x")["result"],
            "failed-at-assertion",
        )
        self.assertEqual(v(output("FAILED", "conformance-guard: first-refusal"), 101, "a_test", "x")["result"],
                         "guard-not-reached")
        # A guard panic whose diagnostic text embeds `conformance-assert: x` must stay guard-not-reached!
        self.assertEqual(
            v(output("FAILED", "conformance-guard: first (payload \"conformance-assert: x\")"), 101, "a_test", "x")["result"],
            "guard-not-reached",
        )
        self.assertEqual(v(output("FAILED", "index out of bounds"), 101, "a_test", "x")["result"],
                         "unrelated-failure")
        self.assertEqual(v(output("FAILED", "conformance-assert: y"), 101, "a_test", "x")["result"],
                         "unrelated-failure")
        # A caught worker-thread panic naming the assertion + unrelated test failure must NOT count as a kill.
        worker_panic = (
            f"running 1 test\ntest {NATIVE} ... FAILED\n"
            "thread 'worker' panicked at src/worker.rs:1:1:\nconformance-assert: x\n"
            f"thread '{NATIVE}' panicked at src/owner/tests.rs:1:1:\nindex out of bounds\n"
        )
        self.assertEqual(v(worker_panic, 101, "a_test", "x")["result"], "unrelated-failure")
        # A marker printed to stdout before an unrelated panic must NOT count as a kill.
        spurious = (
            f"running 1 test\nconformance-assert: x\ntest {NATIVE} ... FAILED\n"
            f"thread '{NATIVE}' panicked at src/owner/tests.rs:1:1:\nindex out of bounds\n"
        )
        self.assertEqual(v(spurious, 101, "a_test", "x")["result"], "unrelated-failure")
        # An unrelated assert_eq! whose multiline Debug value embeds a line
        # starting with `conformance-assert: x` must NOT count as a kill.
        multiline_debug = (
            f"running 1 test\ntest {NATIVE} ... FAILED\n"
            f"thread '{NATIVE}' panicked at src/owner/tests.rs:1:1:\n"
            "assertion `left == right` failed\n"
            "  left: \"mismatch\\n\nconformance-assert: x\"\n"
            " right: \"ok\"\n"
        )
        self.assertEqual(v(multiline_debug, 101, "a_test", "x")["result"], "unrelated-failure")
        self.assertEqual(v("", None, "a_test", "x", timed_out=True)["result"], "timeout")
        self.assertEqual(v("", -9, "a_test", "x")["result"], "crash")
        self.assertEqual(v("running 0 tests\n", 0, "a_test", "x")["result"], "not-exactly-one-test")
        self.assertEqual(v(output("ignored"), 0, "a_test", "x")["result"], "skipped")
        # clean_env clears ambient MQTTIUMD_TEST_BROKER_ARGS and RUSTUP_TOOLCHAIN,
        # and receipt HELPERS includes review_hashes.py.
        self.assertIn("conformance/review_hashes.py", run.HELPERS)
        import os  # noqa: PLC0415
        old_args = os.environ.get("MQTTIUMD_TEST_BROKER_ARGS")
        old_tc = os.environ.get("RUSTUP_TOOLCHAIN")
        os.environ["MQTTIUMD_TEST_BROKER_ARGS"] = "--io-threads 0"
        os.environ["RUSTUP_TOOLCHAIN"] = "nightly"
        try:
            env = run.clean_env()
            self.assertNotIn("MQTTIUMD_TEST_BROKER_ARGS", env)
            self.assertNotIn("RUSTUP_TOOLCHAIN", env)
        finally:
            if old_args is None:
                os.environ.pop("MQTTIUMD_TEST_BROKER_ARGS", None)
            else:
                os.environ["MQTTIUMD_TEST_BROKER_ARGS"] = old_args
            if old_tc is None:
                os.environ.pop("RUSTUP_TOOLCHAIN", None)
            else:
                os.environ["RUSTUP_TOOLCHAIN"] = old_tc

    def test_witness_features(self):
        native = {"witness": {"kind": "native"}}
        self.assertEqual(run.witness_features(native), [])
        hooks = {"witness": {"kind": "native", "features": ["test-hooks"]}}
        self.assertEqual(run.witness_features(hooks), ["test-hooks"])
        for bad in ({"kind": "native", "features": ["mutants"]},
                    {"kind": "native", "features": ["test-hooks", "test-hooks"]},
                    {"kind": "wire", "features": ["test-hooks"]}):
            with self.assertRaises(ValueError):
                run.witness_features({"witness": bad})

    def test_wire(self):
        ok = {"guard": True, "passed": True, "reason": "ok", "observed": ""}
        killed = {"guard": True, "passed": False, "reason": "rule:none", "observed": ""}
        other = {"guard": True, "passed": False, "reason": "consistency", "observed": ""}
        unreached = {"guard": False, "passed": None, "reason": "drain idle", "observed": ""}
        self.assertEqual(run.wire_verdict(ok, [], "rule:none")["result"], "passed")
        self.assertEqual(run.wire_verdict(killed, [], "rule:none")["result"], "failed-at-assertion")
        self.assertEqual(run.wire_verdict(other, [], "rule:none")["result"], "unrelated-failure")
        self.assertEqual(run.wire_verdict(unreached, [], "rule:none")["result"], "guard-not-reached")
        self.assertEqual(run.wire_verdict(killed, ["panic"], "rule:none")["result"], "crash")

    def test_certified_is_recomputed_from_the_results(self):
        runtime = {"dirty": False, "baseline": {"build_ok": True, "result": "passed"},
                   "switched_off": {"build_ok": True, "result": "passed", "reached": False},
                   "mutant": {"kind": "runtime", "name": "m", "defined": True, "build_ok": True, "reached": True,
                              "result": "failed-at-assertion"},
                   "certified": True}
        diff = {"dirty": False, "baseline": {"build_ok": True, "result": "passed"},
                "mutant": {"kind": "diff", "applied": True, "scope_errors": [], "build_ok": True,
                           "result": "failed-at-assertion"},
                "certified": True}
        self.assertTrue(run.certified(runtime)[0])
        self.assertTrue(run.certified(diff)[0])
        cases = []
        for good in (runtime, diff):
            cases += [
                (good, {"mutant": {**good["mutant"], "result": "passed"}}, "survived"),
                (good, {"mutant": {**good["mutant"], "result": "timeout"}}, "not killed"),
                (good, {"mutant": {**good["mutant"], "result": "crash"}}, "not killed"),
                (good, {"mutant": {**good["mutant"], "result": "unrelated-failure"}}, "not killed"),
                (good, {"mutant": {**good["mutant"], "result": "guard-not-reached"}}, "not killed"),
                (good, {"mutant": {**good["mutant"], "result": "skipped"}}, "not killed"),
                (good, {"mutant": {**good["mutant"], "build_ok": False}}, "did not build"),
                (good, {"baseline": {"build_ok": True, "result": "guard-not-reached"}}, "baseline did not pass"),
                (good, {"dirty": True}, "not clean"),
                (good, {"dirty": None}, "not clean"),
                (good, {"mutant": {k: v for k, v in good["mutant"].items() if k != "kind"}}, "no kind"),
            ]
        cases += [
            (runtime, {"mutant": {**runtime["mutant"], "reached": False}}, "not reached"),
            (runtime, {"mutant": {**runtime["mutant"], "defined": False}}, "not defined"),
            (runtime, {"switched_off": {**runtime["switched_off"], "result": "unrelated-failure"}}, "no mutant selected"),
            (runtime, {"switched_off": {**runtime["switched_off"], "reached": True}}, "reached with none"),
            (runtime, {"switched_off": {}}, "no mutant selected"),
            (diff, {"mutant": {**diff["mutant"], "scope_errors": ["x"]}}, "product-only"),
            (diff, {"mutant": {**diff["mutant"], "applied": False}}, "did not apply"),
        ]
        for good, change, why in cases:
            receipt = {key: value for key, value in {**good, **change}.items() if value is not None}
            ok, reason = run.certified(receipt)  # the recorded flag stays True: it is never read
            self.assertFalse(ok, (change, why))
            self.assertIn(why, reason)

    def test_every_distinct_claim_has_a_receipt_file_of_its_own(self):
        claim = {"version": "5.0", "statement": "MQTT-1.0.0-1", "assertion": "a",
                 "witness": {"kind": "native", "file": "f.rs", "test": "t_v5"}}
        other_version = dict(claim, version="3.1.1", witness={"kind": "native", "file": "f.rs", "test": "t_v311"})
        other_witness = dict(claim, witness={"kind": "native", "file": "f.rs", "test": "u_v5"})
        same_version_names = dict(other_version, version="5.0")
        slugs = [run.receipt_slug(c) for c in (claim, other_version, other_witness, same_version_names)]
        self.assertEqual(len(set(slugs)), len(slugs))
        self.assertEqual(run.receipt_slug(claim), run.receipt_slug(dict(claim)))
        self.assertTrue(all(re.fullmatch(r"[A-Za-z0-9._-]+", slug) for slug in slugs))
        keys = [run.claim_key(c) for c in run.load_claims()]
        self.assertEqual(len({run.receipt_slug(c) for c in run.load_claims()}), len(set(keys)))

    def test_a_mutant_touches_product_source_only(self):
        patch = "--- a/{0}\n+++ b/{0}\n@@ -1 +1 @@\n-a\n+b\n"
        self.assertEqual(run.check_mutant(patch.format("mqttiumd/crates/mqttiumd/src/codec.rs")), [])
        for path in ("mqttiumd/crates/mqttiumd-core/src/owner/tests.rs", "mqttiumd/crates/mqttiumd/tests/x.rs",
                     "mqttiumd/conformance/run.py", "mqttiumd/crates/mqttiumd/src/runtime_tests.rs"):
            self.assertTrue(run.check_mutant(patch.format(path)), path)
        self.assertTrue(run.check_mutant(""))


class Checker(unittest.TestCase):
    """check.py on a copy of the conformance directory in a scratch git tree."""

    @classmethod
    def setUpClass(cls):
        # The maintained tree as it stands (tracked and new files), in a
        # scratch git repository of its own: digests are computed there.
        cls.base = Path(tempfile.mkdtemp()) / "repo"
        cls.base.mkdir()
        real = HERE.parents[1]
        commit = ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm"]
        (cls.base / check.CLAIMS).parent.mkdir(parents=True)
        (cls.base / check.CLAIMS).write_text(json.dumps({"schema": check.CLAIMS_SCHEMA, "claims": []}),
                                             encoding="utf-8")
        for args in (["init", "-q"], ["add", "-A"], [*commit, "an empty register"]):
            subprocess.run(["git", *args], cwd=cls.base, check=True, capture_output=True)
        saved_base = check.MIGRATION_BASE
        cls.addClassCleanup(setattr, check, "MIGRATION_BASE", saved_base)
        check.MIGRATION_BASE = subprocess.run(["git", "rev-parse", "HEAD"], cwd=cls.base, check=True,
                                              capture_output=True, text=True).stdout.strip()
        files = subprocess.run(["git", "ls-files", "-z", "-co", "--exclude-standard", "mqttiumd", "docs/spec"],
                               cwd=real, check=True, capture_output=True).stdout
        subprocess.run(f"tar cf - --null -T - | tar xf - -C {cls.base}", shell=True, cwd=real, input=files,
                       check=True)
        for args in (["add", "-A"], [*commit, "fixture"]):
            subprocess.run(["git", *args], cwd=cls.base, check=True, capture_output=True)
        # Re-anchor reviewed.at to this scratch commit so every Checker test runs
        # with real historical reviewed.at verification enabled (no bypass).
        cls.base_commit = subprocess.run(
            ["git", "rev-parse", "--short=8", "HEAD"],
            cwd=cls.base,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        claims_file = cls.base / check.CLAIMS
        claims_data = json.loads(claims_file.read_text(encoding="utf-8"))
        for c in claims_data["claims"]:
            if "reviewed" in c:
                c["reviewed"]["at"] = cls.base_commit
        claims_file.write_text(json.dumps(claims_data, indent=2) + "\n", encoding="utf-8")
        # The scratch history does not hold the ledger's base: it starts at a base
        # of its own, whose empty register gives an empty ledger, and its reviews
        # all come after. ReviewMigration tests a ledger that carries reviews.
        (cls.base / check.MIGRATION).write_text(json.dumps(check.migration_document([])), encoding="utf-8")
        subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qam", "anchor reviewed.at"],
            cwd=cls.base,
            check=True,
            capture_output=True,
        )

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.base.parent, ignore_errors=True)

    def setUp(self):
        self.root = Path(tempfile.mkdtemp()) / "repo"
        subprocess.run(["cp", "-a", str(self.base), str(self.root)], check=True)
        self.claims = json.loads((self.root / check.CLAIMS).read_text())["claims"]

    def tearDown(self):
        shutil.rmtree(self.root.parent, ignore_errors=True)

    def git(self, *args):
        subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True)

    def errors(self, receipts=None):
        _, errors = check.validate(self.root, receipts)
        return errors

    def receipt_dir(self, change=None):
        directory = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        for claim in self.claims:
            key = f"{claim['version']}:{claim['statement']}:{check.claim_witness(claim)}:{claim['assertion']}"
            receipt = {"schema": run.SCHEMA, "claim": key, "digests": run.digests(claim, root=self.root),
                       "dirty": False, "baseline": {"build_ok": True, "result": "passed"},
                       "switched_off": {"build_ok": True, "result": "passed", "reached": False},
                       "mutant": {"kind": run.mutant_kind(claim), "defined": True, "reached": True, "applied": True,
                                  "scope_errors": [], "build_ok": True, "result": "failed-at-assertion"},
                       "certified": True}
            if change:
                change(receipt)
            (directory / (run.receipt_slug(claim) + ".json")).write_text(json.dumps(receipt))
        return directory

    def test_the_register_and_its_receipts_are_accepted(self):
        self.assertEqual(self.errors(), [])
        self.assertEqual(self.errors(self.receipt_dir()), [])

    def test_a_receipt_that_does_not_certify_is_refused(self):
        def survived(receipt):
            receipt["mutant"]["result"] = "passed"
        self.assertTrue(any("the mutant survived" in e for e in self.errors(self.receipt_dir(survived))))

        def timeout(receipt):
            receipt["mutant"]["result"] = "timeout"
        self.assertTrue(any("not killed" in e for e in self.errors(self.receipt_dir(timeout))))

    def test_a_stale_or_missing_receipt_is_refused(self):
        directory = self.receipt_dir()
        codec = self.root / "mqttiumd/crates/mqttiumd/src/codec.rs"
        codec.write_text("fn x() { changed() }\n")
        self.assertTrue(any("uncommitted changes" in e for e in self.errors(directory)))
        self.git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qam", "product changed")
        self.assertTrue(any("stale (crates_tree" in e for e in self.errors(directory)))
        # Uncommitted Cargo.toml edit also invalidates receipts.
        self.git("reset", "--hard", "HEAD~1")
        cargo_toml = self.root / "mqttiumd/Cargo.toml"
        saved_toml = cargo_toml.read_text(encoding="utf-8")
        cargo_toml.write_text(saved_toml + "\n# edited\n", encoding="utf-8")
        self.assertTrue(any("uncommitted changes" in e for e in self.errors(directory)))
        cargo_toml.write_text(saved_toml, encoding="utf-8")
        empty = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, empty, ignore_errors=True)
        self.assertTrue(any("missing from" in e for e in self.errors(empty)))

    def test_a_certified_row_needs_a_claim_per_citation(self):
        register_path = self.root / check.REGISTER
        register = json.loads(register_path.read_text())
        rows = [e for e in register["versions"]["5.0"] if e.get("certification") == "certified"]
        self.assertTrue(rows, "the register certifies nothing")
        saved = rows[0]["evidence"]
        rows[0]["evidence"] = [{key: item[key] for key in ("file", "test")} for item in saved if "file" in item]
        rows[0]["evidence"] = rows[0]["evidence"] or [{"file": "mqttiumd/crates/mqttiumd-core/src/owner/tests.rs",
                                                       "test": "a_refused_qos2_publish_identifier_can_start_a_new_admission"}]
        register_path.write_text(json.dumps(register))
        self.assertTrue(any("cites at least one claim" in e for e in self.errors()))
        rows[0]["evidence"] = saved
        rows[0]["evidence"].append({"file": "mqttiumd/crates/mqttiumd-core/src/owner/tests.rs",
                                    "test": "a_refused_qos2_publish_identifier_can_start_a_new_admission",
                                    "assertion": "unknown"})
        register_path.write_text(json.dumps(register))
        self.assertTrue(any("no claim in" in e for e in self.errors()))
        rows[0]["evidence"].pop()
        rows[0]["evidence_kind"] = "partial"
        register_path.write_text(json.dumps(register))
        self.assertTrue(any("only a covered direct statement is certified" in e for e in self.errors()))

    def test_one_native_witness_may_back_a_row_through_two_assertions_but_not_one_twice(self):
        register_path = self.root / check.REGISTER
        register = json.loads(register_path.read_text())
        rows = [e for e in register["versions"]["3.1.1"] if e["id"] == "MQTT-3.1.2-6"]
        self.assertEqual(len([c for c in rows[0]["evidence"] if "assertion" in c]), 2)
        self.assertEqual(self.errors(), [])
        rows[0]["evidence"].append(dict(rows[0]["evidence"][0]))
        register_path.write_text(json.dumps(register))
        self.assertTrue(any("is listed twice" in e for e in self.errors()))

    def test_certified_needs_every_claim_reviewed_sound(self):
        register_path, claims_path = self.root / check.REGISTER, self.root / check.CLAIMS
        register = json.loads(register_path.read_text())
        row = next(e for e in register["versions"]["5.0"] if e.get("certification") == "certified")
        cited = {item["assertion"] for item in row["evidence"] if "assertion" in item}
        data = json.loads(claims_path.read_text())
        claim = next(c for c in data["claims"]
                     if c["version"] == "5.0" and c["statement"] == row["id"] and c["assertion"] in cited)
        claim["review"] = {"verdict": "weaker", "source": "audit:test", "note": "a weaker requirement"}
        claims_path.write_text(json.dumps(data))
        self.assertTrue(any("a certified row has only claims a review found sound" in e for e in self.errors()))
        row["certification"] = "killed-unreviewed"
        register_path.write_text(json.dumps(register))
        self.assertEqual(self.errors(), [])
        claim["review"] = {"verdict": "sound", "source": "fixed"}
        claim.pop("excludes", None)
        claim.pop("reviewed", None)
        claims_path.write_text(json.dumps(data))
        self.assertTrue(any("states the violating behaviour it excludes" in e for e in self.errors()))
        claim["excludes"] = "A broker that does otherwise would fail this."
        w_sha, m_sha = check.review_digests(self.root, claim)
        claim["reviewed"] = {
            "by": "an independent reader",
            "at": self.base_commit,
            "witness": w_sha,
            "mutant": m_sha,
        }
        claims_path.write_text(json.dumps(data))
        self.assertTrue(any("it is certified" in e for e in self.errors()))

    def test_a_claim_that_needs_work_or_was_fixed_does_not_certify(self):
        """A sound review does not certify a claim the full pass tagged A or B,
        nor one its author fixed since: the row is killed-unreviewed."""
        register_path, claims_path = self.root / check.REGISTER, self.root / check.CLAIMS
        register = json.loads(register_path.read_text())
        row = next(e for e in register["versions"]["5.0"] if e.get("certification") == "certified")
        cited = {item["assertion"] for item in row["evidence"] if "assertion" in item}
        data = json.loads(claims_path.read_text())
        claim = next(c for c in data["claims"]
                     if c["version"] == "5.0" and c["statement"] == row["id"] and c["assertion"] in cited)
        self.assertEqual(check.claim_status(claim, actual=check.review_digests(self.root, claim)), "certified")
        # Without verified digests, claim_status fails closed.
        self.assertNotEqual(check.claim_status(claim), "certified")
        for extra, status in (({"needs": "B", "finding": "one value only => add a boundary"}, "needs-B"),
                              ({"fixed": {"at": "a8eafed7", "excludes": "A broker that ... would fail this."}},
                               "fixed, awaiting review")):
            for key in ("reviewed", "excludes"):
                claim.pop(key, None)
            claim["review"] = {"verdict": "weaker", "source": "audit:test"}
            claim.update(extra)
            self.assertEqual(check.claim_status(claim), status)
            claims_path.write_text(json.dumps(data))
            self.assertTrue(any("a certified row has only claims a review found sound" in e for e in self.errors()))
            row["certification"] = "killed-unreviewed"
            register_path.write_text(json.dumps(register))
            self.assertEqual([e for e in self.errors() if "SUMMARY" not in e and "summary" not in e], [])
            row["certification"] = "certified"
            register_path.write_text(json.dumps(register))
            for key in extra:
                del claim[key]

    def test_certified_needs_excludes_and_reviewed(self):
        """Review is a condition of the grade: a sound verdict without the
        violating behaviour the witness excludes, or without who reviewed it
        at which commit, does not certify a row."""
        register_path, claims_path = self.root / check.REGISTER, self.root / check.CLAIMS
        register = json.loads(register_path.read_text())
        row = next(e for e in register["versions"]["5.0"] if e.get("certification") == "certified")
        cited = {item["assertion"] for item in row["evidence"] if "assertion" in item}
        data = json.loads(claims_path.read_text())
        claim = next(c for c in data["claims"]
                     if c["version"] == "5.0" and c["statement"] == row["id"] and c["assertion"] in cited)
        self.assertTrue(check.is_sound(claim, actual=check.review_digests(self.root, claim)))
        saved = dict(claim)

        def refused_unless_killed_unreviewed(expected):
            claims_path.write_text(json.dumps(data))
            errors = self.errors()
            self.assertTrue(any(expected in e for e in errors), errors)
            row["certification"] = "killed-unreviewed"
            register_path.write_text(json.dumps(register))
            self.assertEqual([e for e in self.errors() if "SUMMARY" not in e and "summary" not in e], [])
            row["certification"] = "certified"
            register_path.write_text(json.dumps(register))
            claim.clear()
            claim.update(saved)

        # No `reviewed`: the author's own verdict does not certify.
        del claim["reviewed"]
        refused_unless_killed_unreviewed("each with excludes and reviewed")
        # No `excludes`: a sound verdict states what it excludes, whatever the grade.
        del claim["excludes"]
        claims_path.write_text(json.dumps(data))
        self.assertTrue(any("states the violating behaviour it excludes" in e for e in self.errors()))
        claim.clear()
        claim.update(saved)
        # A malformed `reviewed` is refused whatever the grade.
        good_sha = "a" * 64
        for bad in (
            {"by": "someone"},
            {"by": "someone", "at": "a8eafed7"},
            {"by": "", "at": "a8eafed7", "witness": good_sha, "mutant": good_sha},
            {"by": "someone", "at": "HEAD", "witness": good_sha, "mutant": good_sha},
            {"by": "someone", "at": "a8eafed7", "witness": "short", "mutant": good_sha},
            {"by": "someone", "at": "a8eafed7", "witness": good_sha, "mutant": "A" * 64},
        ):
            claim["reviewed"] = bad
            claims_path.write_text(json.dumps(data))
            self.assertTrue(any("reviewed is {by:" in e for e in self.errors()), bad)
            claim.clear()
            claim.update(saved)
        # A `reviewed` without the reviewer's verdict.
        del claim["review"]
        claims_path.write_text(json.dumps(data))
        self.assertTrue(any("records the reviewer's verdict" in e for e in self.errors()))
        claim.clear()
        claim.update(saved)
        claims_path.write_text(json.dumps(data))
        self.assertEqual(self.errors(), [])

    def test_editing_witness_or_mutant_demotes_reviewed_claim(self):
        """Binding `reviewed` to witness and mutant SHA-256 digests demotes
        stale reviews on edits without false demotions on unrelated code."""
        # 1. Editing a wire witness demotes its certified claims.
        wire_claim = next(c for c in self.claims if c["witness"]["kind"] == "wire" and "reviewed" in c)
        wire_path = self.root / wire_claim["witness"]["file"]
        saved_wire = wire_path.read_text(encoding="utf-8")
        # A comment is not part of what was reviewed.
        wire_path.write_text(saved_wire + "\n# edited\n", encoding="utf-8")
        self.assertEqual(self.errors(), [])
        edited_wire = re.sub(r'(?m)^(doc = "+)', r"\1Edited. ", saved_wire, count=1)
        self.assertNotEqual(edited_wire, saved_wire)
        wire_path.write_text(edited_wire, encoding="utf-8")
        errors = self.errors()
        self.assertTrue(any("reviewed is stale (witness changed" in e for e in errors), errors)
        self.assertTrue(any("a certified row has only claims a review found sound" in e for e in errors), errors)
        wire_path.write_text(saved_wire, encoding="utf-8")
        self.assertEqual(self.errors(), [])

        # 2. Editing one native #[test] demotes ONLY claims on that test, not another test in the same file.
        pending = [c for c in self.claims if c["witness"]["file"].endswith("pending_wire.rs") and "reviewed" in c]
        target = pending[0]
        sibling = next(c for c in pending if c["witness"]["test"] != target["witness"]["test"])
        pw_path = self.root / target["witness"]["file"]
        saved_pw = pw_path.read_text(encoding="utf-8")
        sig = f"fn {target['witness']['test']}()"
        self.assertIn(sig, saved_pw)
        pw_path.write_text(saved_pw.replace(sig, sig + " /* edited */", 1), encoding="utf-8")
        self.assertEqual(self.errors(), [])
        pw_path.write_text(saved_pw.replace(sig, "#[ignore]\n" + sig, 1), encoding="utf-8")
        errors = self.errors()
        self.assertTrue(
            any(target["assertion"] in e and "reviewed is stale (witness changed" in e for e in errors),
            errors,
        )
        self.assertFalse(
            any(sibling["assertion"] in e and "reviewed is stale" in e for e in errors),
            errors,
        )

        # 3. Editing a shared helper in a native witness file demotes claims in that file.
        pw_path.write_text(saved_pw + "\nconst _SHARED: u8 = 0;\n", encoding="utf-8")
        errors = self.errors()
        self.assertTrue(
            any(sibling["assertion"] in e and "reviewed is stale (witness changed" in e for e in errors),
            errors,
        )
        pw_path.write_text(saved_pw, encoding="utf-8")
        self.assertEqual(self.errors(), [])

        # 4. Editing production code outside #[cfg(test)] mod tests in codec.rs does NOT demote codec claims.
        codec_path = self.root / "mqttiumd/crates/mqttiumd/src/codec.rs"
        saved_codec = codec_path.read_text(encoding="utf-8")
        codec_path.write_text(saved_codec.replace("if flags & 0x40 != 0 {", "if flags & 0x40 != 0x0 {", 1), encoding="utf-8")
        self.assertEqual(self.errors(), [])
        codec_path.write_text(saved_codec, encoding="utf-8")

        # 5. Editing a diff mutant demotes its reviewed claim.
        diff_claim = next(c for c in self.claims if "diff" in c["mutant"] and "reviewed" in c)
        diff_path = self.root / diff_claim["mutant"]["diff"]
        saved_diff = diff_path.read_text(encoding="utf-8")
        diff_path.write_text(saved_diff + "\n", encoding="utf-8")
        errors = self.errors()
        self.assertTrue(
            any(diff_claim["assertion"] in e and "reviewed is stale (mutant changed" in e for e in errors),
            errors,
        )
        diff_path.write_text(saved_diff, encoding="utf-8")
        self.assertEqual(self.errors(), [])

        # 6. Editing normal product code in runtime.rs outside #[cfg(feature = "mutants")] demotes nothing;
        #    editing a mutant's #[cfg(feature = "mutants")] block demotes ONLY that claim.
        rt_path = self.root / "mqttiumd/crates/mqttiumd/src/runtime.rs"
        saved_rt = rt_path.read_text(encoding="utf-8")
        rt_path.write_text("// unrelated product edit\n" + saved_rt, encoding="utf-8")
        self.assertEqual(self.errors(), [])
        marker = "Mutant::PingreqBeforeConnack"
        self.assertIn(marker, saved_rt)
        rt_path.write_text(saved_rt.replace(marker, marker + " /* edited */", 1), encoding="utf-8")
        errors = self.errors()
        self.assertTrue(
            any("connack-first" in e and "reviewed is stale (mutant changed" in e for e in errors),
            errors,
        )
        stale_claims = [e for e in errors if "reviewed is stale (mutant changed" in e]
        self.assertEqual(len(stale_claims), 1, stale_claims)
        rt_path.write_text(saved_rt, encoding="utf-8")
        self.assertEqual(self.errors(), [])

        # 7. Editing mutant::with_alias (callee of codec.rs:2697) demotes publish-alias-zero,
        #    and editing shared selection logic (`active`) demotes runtime mutants.
        mut_path = self.root / "mqttiumd/crates/mqttiumd/src/mutant.rs"
        saved_mut = mut_path.read_text(encoding="utf-8")
        self.assertIn("pub fn with_alias(", saved_mut)
        mut_path.write_text(
            saved_mut.replace("pub fn with_alias(", "pub fn with_alias(/* edited */", 1),
            encoding="utf-8",
        )
        errors = self.errors()
        self.assertTrue(
            any("alias-never-zero" in e and "reviewed is stale (mutant changed" in e for e in errors),
            errors,
        )
        mut_path.write_text(
            saved_mut.replace("pub fn active(mutant: Mutant) -> bool {", "pub fn active(mutant: Mutant) -> bool { /* edited */", 1),
            encoding="utf-8",
        )
        errors = self.errors()
        self.assertTrue(any("reviewed is stale (mutant changed" in e for e in errors), errors)
        mut_path.write_text(saved_mut, encoding="utf-8")
        self.assertEqual(self.errors(), [])

        # 8. Adding #[cfg(target_arch = "aarch64")] above a mutant site demotes it,
        #    while editing the standalone `if flags & 0x40 != 0` after codec.rs:699 does NOT.
        saved_codec = codec_path.read_text(encoding="utf-8")
        self.assertIn("if flags & 0x40 != 0 {", saved_codec)
        codec_path.write_text(
            saved_codec.replace("if flags & 0x40 != 0 {", "if flags & 0x40 != 0 { /* benign */", 1),
            encoding="utf-8",
        )
        self.assertEqual(self.errors(), [])
        alias_site = '#[cfg(feature = "mutants")]\n    if version == Version::V5'
        self.assertIn(alias_site, saved_codec)
        codec_path.write_text(
            saved_codec.replace(alias_site, '#[cfg(target_arch = "aarch64")]\n    ' + alias_site, 1),
            encoding="utf-8",
        )
        errors = self.errors()
        self.assertTrue(
            any("alias-never-zero" in e and "reviewed is stale (mutant changed" in e for e in errors),
            errors,
        )
        codec_path.write_text(saved_codec, encoding="utf-8")
        self.assertEqual(self.errors(), [])

        # 9. Changing claim selector fields (target / features) demotes the review.
        claims_path = self.root / check.CLAIMS
        saved_claims_txt = claims_path.read_text(encoding="utf-8")
        data = json.loads(saved_claims_txt)
        native_c = next(c for c in data["claims"] if c["witness"]["kind"] == "native" and "reviewed" in c)
        native_c["witness"]["target"] = "other_target"
        claims_path.write_text(json.dumps(data), encoding="utf-8")
        errors = self.errors()
        self.assertTrue(
            any(native_c["assertion"] in e and "reviewed is stale (witness (unavailable) changed" in e for e in errors),
            errors,
        )
        data = json.loads(saved_claims_txt)
        native_c = next(
            c
            for c in data["claims"]
            if c["witness"]["kind"] == "native"
            and "reviewed" in c
            and not c["witness"].get("features")
        )
        native_c["witness"]["features"] = ["test-hooks"]
        claims_path.write_text(json.dumps(data), encoding="utf-8")
        errors = self.errors()
        self.assertTrue(
            any(native_c["assertion"] in e and "reviewed is stale (witness changed" in e for e in errors),
            errors,
        )
        claims_path.write_text(saved_claims_txt, encoding="utf-8")
        self.assertEqual(self.errors(), [])

        # 10. Unavailable digest fails closed (ambiguous short test name in two modules
        #     without a unique qualified path) and `claim_status` never certifies when None.
        self.assertNotEqual(check.claim_status(target, actual=(None, target["reviewed"]["mutant"])), "certified")
        self.assertNotEqual(check.claim_status(target, actual=(None, None)), "certified")
        dup_file = self.root / target["witness"]["file"]
        dup_saved = dup_file.read_text(encoding="utf-8")
        dup_file.write_text(
            dup_saved + f"\nmod dup_shadow {{ #[test] fn {target['witness']['test']}() {{}} }}\n",
            encoding="utf-8",
        )
        # Drop qualified `path` on the claim so the duplicate short name is ambiguous -> fails closed!
        data = json.loads(saved_claims_txt)
        for c in data["claims"]:
            if c["witness"].get("test") == target["witness"]["test"]:
                c["witness"].pop("path", None)
        claims_path.write_text(json.dumps(data), encoding="utf-8")
        errors = self.errors()
        self.assertTrue(
            any("witness (unavailable)" in e and "could not be resolved uniquely" in " | ".join(errors) for e in errors),
            errors,
        )
        dup_file.write_text(dup_saved, encoding="utf-8")
        claims_path.write_text(saved_claims_txt, encoding="utf-8")
        self.assertEqual(self.errors(), [])

        # 11. Backfilling current hashes under an older reviewed.at commit is refused when commit exists in git.
        head_before = subprocess.run(
            ["git", "rev-parse", "--short=8", "HEAD"],
            cwd=self.root,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        wire_path.write_text(edited_wire, encoding="utf-8")
        self.git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qam", "edit wire witness")
        new_w, new_m = check.review_digests(self.root, wire_claim)
        data = json.loads(claims_path.read_text(encoding="utf-8"))
        for c in data["claims"]:
            if c["witness"].get("file") == wire_claim["witness"]["file"] and "reviewed" in c:
                cw, cm = check.review_digests(self.root, c)
                c["reviewed"]["at"] = head_before
                c["reviewed"]["witness"] = cw
                c["reviewed"]["mutant"] = cm
        claims_path.write_text(json.dumps(data), encoding="utf-8")
        errors = self.errors()
        self.assertTrue(
            any("do not backfill hashes under an older commit" in e for e in errors),
            errors,
        )

    def test_review_hashes_raw_string_and_external_mod_and_called_test(self):
        """Raw strings cannot forge #[test]; external `mod` files and called
        sibling #[test] functions are bound; unresolvable `mod` fails closed."""
        import review_hashes  # noqa: PLC0415

        scratch = Path(tempfile.mkdtemp())
        try:
            tests_dir = scratch / "mqttiumd/crates/demo/tests"
            tests_dir.mkdir(parents=True)
            helper = tests_dir / "support.rs"
            helper.write_text("pub fn check() { assert!(true, \"conformance-assert: ok\"); }\n", encoding="utf-8")
            witness = tests_dir / "w.rs"
            witness.write_text(
                'mod support;\n'
                'const RAW: &str = r#"#[test]\nfn decoy() { let a = 1; }"#;\n'
                '#[test]\nfn called_sibling() { let _ = RAW; support::check(); }\n'
                '#[test]\nfn target_test() { called_sibling(); }\n'
                '#[test]\nfn unrelated_test() { assert!(true); }\n',
                encoding="utf-8",
            )
            claim = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "file": "mqttiumd/crates/demo/tests/w.rs", "test": "target_test"},
                "mutant": {"diff": "m.mutant"},
            }
            d0 = review_hashes.DigestIndex(scratch).witness_digest(claim)
            self.assertIsNotNone(d0)
            # Editing unrelated_test leaves digest unchanged.
            witness.write_text(witness.read_text().replace("assert!(true);", "assert!(1 == 1);"), encoding="utf-8")
            self.assertEqual(review_hashes.DigestIndex(scratch).witness_digest(claim), d0)
            # Editing raw string decoy changes digest (NOT stripped as sibling test).
            witness.write_text(witness.read_text().replace("let a = 1;", "let a = 2;"), encoding="utf-8")
            d1 = review_hashes.DigestIndex(scratch).witness_digest(claim)
            self.assertNotEqual(d1, d0)
            # Editing called_sibling changes digest (NOT stripped).
            witness.write_text(witness.read_text().replace("let _ = RAW;", "let _x = RAW;"), encoding="utf-8")
            d2 = review_hashes.DigestIndex(scratch).witness_digest(claim)
            self.assertNotEqual(d2, d1)
            # Editing external support.rs changes digest.
            helper.write_text("pub fn check() { /* weakened */ }\n", encoding="utf-8")
            d3 = review_hashes.DigestIndex(scratch).witness_digest(claim)
            self.assertNotEqual(d3, d2)
            # Removing support.rs fails closed (returns None).
            helper.unlink()
            self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(claim))
        finally:
            shutil.rmtree(scratch, ignore_errors=True)

    def test_review_hashes_r2_hardening(self):
        """Regression tests for AUDIT-C3-R2: VARIABLE after backslash-newline,
        no-space cfg, mutant helper attrs, local helper caller edges, crate-root
        mod resolution, brace include_str!, outermost cfg(test), exact path,
        missing reviewed.at commit, and 5-line comment gap before #[test]."""
        import review_hashes  # noqa: PLC0415

        # 1. Changing VARIABLE (after backslash-newline at mutant.rs:21) or adding an
        #    arch cfg attribute above with_alias in mutant.rs demotes publish-alias-zero.
        mut_path = self.root / "mqttiumd/crates/mqttiumd/src/mutant.rs"
        saved_mut = mut_path.read_text(encoding="utf-8")
        alias_c = next(c for c in self.claims if c["mutant"] == {"runtime": "publish-alias-zero"})
        orig_m = review_hashes.DigestIndex(self.root).mutant_digest(alias_c)
        self.assertIsNotNone(orig_m)
        self.assertIn('pub const VARIABLE: &str = "MQTTIUMD_MUTANT";', saved_mut)
        mut_path.write_text(saved_mut.replace('"MQTTIUMD_MUTANT"', '"OTHER_VAR"', 1), encoding="utf-8")
        self.assertNotEqual(review_hashes.DigestIndex(self.root).mutant_digest(alias_c), orig_m)
        mut_path.write_text(
            saved_mut.replace("pub fn with_alias(", '#[cfg(target_arch = "aarch64")]\npub fn with_alias(', 1),
            encoding="utf-8",
        )
        self.assertNotEqual(review_hashes.DigestIndex(self.root).mutant_digest(alias_c), orig_m)
        mut_path.write_text(saved_mut, encoding="utf-8")

        # 2. Nonexistent reviewed.at commit fails closed.
        claims_path = self.root / check.CLAIMS
        saved_claims = claims_path.read_text(encoding="utf-8")
        data = json.loads(saved_claims)
        first_rev = next(c for c in data["claims"] if "reviewed" in c)
        first_rev["reviewed"]["at"] = "deadbeef"
        claims_path.write_text(json.dumps(data), encoding="utf-8")
        errors = self.errors()
        self.assertTrue(any("not in git history" in e for e in errors), errors)
        claims_path.write_text(saved_claims, encoding="utf-8")

        # 3. Synthetic Rust checks: crate-root mod resolution, include_str!{}, outermost
        #    cfg(test), exact path mismatch, no-space cfg, local helper caller edge, 5 comments.
        scratch = Path(tempfile.mkdtemp())
        try:
            tests_dir = scratch / "mqttiumd/crates/demo/tests"
            (tests_dir / "w").mkdir(parents=True)
            (tests_dir / "support.rs").write_text('pub fn real() { assert!(true, "conformance-assert: ok"); }\n')
            (tests_dir / "w/support.rs").write_text("pub fn decoy() {}\n")
            (tests_dir / "case.txt").write_text("v1\n")
            w_path = tests_dir / "w.rs"
            w_path.write_text(
                'mod support;\n'
                'const DATA: &str = include_str!{"case.txt"};\n'
                '#[test]\n// c1\n// c2\n// c3\n// c4\n// c5\n'
                'fn proof() { let _ = DATA; support::real(); }\n'
                'fn uncalled() { assert!(false, "conformance-assert: ok-longer"); }\n'
            )
            self.assertTrue(check.has_test(w_path, "proof"))
            good_c = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "file": "mqttiumd/crates/demo/tests/w.rs", "test": "proof", "target": "w", "path": "proof"},
                "mutant": {"diff": "m.mutant"},
            }
            d0 = review_hashes.DigestIndex(scratch).witness_digest(good_c)
            self.assertIsNotNone(d0)
            # Mismatching path `other::proof` fails closed even though `proof` is unique.
            bad_path_c = copy.deepcopy(good_c)
            bad_path_c["witness"]["path"] = "other::proof"
            self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(bad_path_c))
            # Editing real tests/support.rs (NOT tests/w/support.rs) changes digest.
            (tests_dir / "w/support.rs").write_text("pub fn decoy() { /* ignored */ }\n")
            self.assertEqual(review_hashes.DigestIndex(scratch).witness_digest(good_c), d0)
            (tests_dir / "support.rs").write_text('pub fn real() { /* changed */ }\n')
            d1 = review_hashes.DigestIndex(scratch).witness_digest(good_c)
            self.assertNotEqual(d1, d0)
            # Editing include_str!{"case.txt"} changes digest.
            (tests_dir / "case.txt").write_text("v2\n")
            self.assertNotEqual(review_hashes.DigestIndex(scratch).witness_digest(good_c), d1)
            # Reachable text excludes `uncalled` helper's `ok-longer` assertion.
            reachable = review_hashes.DigestIndex(scratch).witness_reachable_text(good_c)
            self.assertNotIn("ok-longer", reachable)

            # Nested #[cfg(test)] mod retains outer cfg(test) helper (`super::h()`).
            src_dir = scratch / "mqttiumd/crates/mqttiumd/src"
            src_dir.mkdir(parents=True)
            nested = src_dir / "nested.rs"
            nested.write_text(
                '#[cfg(test)]\nmod outer {\n'
                '    fn h() -> i32 { 1 }\n'
                '    #[cfg(test)]\n    mod inner {\n'
                '        #[test]\n        fn t() { assert_eq!(super::h(), 1, "conformance-assert: ok"); }\n'
                '    }\n}\n'
            )
            nc = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "file": "mqttiumd/crates/mqttiumd/src/nested.rs", "test": "t", "target": "lib", "path": "nested::outer::inner::t"},
                "mutant": {"diff": "m.mutant"},
            }
            nd0 = review_hashes.DigestIndex(scratch).witness_digest(nc)
            self.assertIsNotNone(nd0)
            nested.write_text(nested.read_text().replace("-> i32 { 1 }", "-> i32 { 2 }"))
            self.assertNotEqual(review_hashes.DigestIndex(scratch).witness_digest(nc), nd0)

            # No-space #[cfg(feature="mutants")] + local gated helper caller edge.
            (src_dir / "mutant.rs").write_text(
                'pub const VARIABLE: &str = "V";\n'
                'macro_rules! mutants { ($($v:ident => $n:literal, $d:literal;)*) => { pub enum Mutant { $($v,)* } } }\n'
                'mutants! { Foo => "foo", "d"; }\n'
                'pub fn named(_: &str) -> Option<Mutant> { None }\n'
                'pub fn selected() -> Option<Mutant> { None }\n'
                'pub fn active(_: Mutant) -> bool { false }\n'
                'pub fn any_of(_: &[Mutant]) -> bool { false }\n'
            )
            (src_dir / "site.rs").write_text(
                '#[cfg(feature="mutants")]\nfn pick() -> bool { crate::mutant::active(crate::mutant::Mutant::Foo) }\n'
                '#[cfg(feature="mutants")]\nfn act() { if pick() { let _ = 1; } }\n'
            )
            mc = {"version": "5.0", "statement": "MQTT-1.0.0-1", "assertion": "ok", "mutant": {"runtime": "foo"}}
            md0 = review_hashes.DigestIndex(scratch).mutant_digest(mc)
            self.assertIsNotNone(md0)
            (src_dir / "site.rs").write_text((src_dir / "site.rs").read_text().replace("let _ = 1;", "let _ = 2;"))
            self.assertNotEqual(review_hashes.DigestIndex(scratch).mutant_digest(mc), md0)
        finally:
            shutil.rmtree(scratch, ignore_errors=True)

    def test_review_hashes_r3_hardening(self):
        """Regression tests for AUDIT-C3-R3: Cargo [[test]] redirect, wire evaluator
        binding, controlling predicate around mutant site, aliased Mutant import
        rejected, #[path = r"real.rs"], dual include_str!/include!, unused external
        function excluded from reachable text, and rust-toolchain.toml dirty check."""
        import review_hashes  # noqa: PLC0415

        # 1. Editing wire_witness.py's outbound-aliases evaluator demotes claim 2.
        ww_path = self.root / "mqttiumd/conformance/wire_witness.py"
        saved_ww = ww_path.read_text(encoding="utf-8")
        c2 = next(c for c in self.claims if c["assertion"] == "alias-never-zero")
        w0 = review_hashes.DigestIndex(self.root).witness_digest(c2)
        self.assertIn('for stimulus_mark, mark in assertion.fields["subscribers"]:', saved_ww)
        ww_path.write_text(
            saved_ww.replace(
                'for stimulus_mark, mark in assertion.fields["subscribers"]:',
                'for stimulus_mark, mark in assertion.fields["subscribers"][:1]:',
                1,
            ),
            encoding="utf-8",
        )
        self.assertNotEqual(review_hashes.DigestIndex(self.root).witness_digest(c2), w0)
        ww_path.write_text(saved_ww, encoding="utf-8")

        # 2. Wrapping codec.rs:2693 in `if packet.is_some()` changes publish-alias-zero digest.
        codec_path = self.root / "mqttiumd/crates/mqttiumd/src/codec.rs"
        saved_codec = codec_path.read_text(encoding="utf-8")
        m0 = review_hashes.DigestIndex(self.root).mutant_digest(c2)
        anchor = '    #[cfg(feature = "mutants")]\n    if version == Version::V5'
        self.assertIn(anchor, saved_codec)
        codec_path.write_text(
            saved_codec.replace(anchor, '    if packet.is_some() {\n' + anchor, 1).replace(
                "            expiry_value_offset,\n        ));\n    }",
                "            expiry_value_offset,\n        ));\n    }\n    }",
                1,
            ),
            encoding="utf-8",
        )
        self.assertNotEqual(review_hashes.DigestIndex(self.root).mutant_digest(c2), m0)
        # Adding an aliased `use crate::mutant::Mutant :: PublishAliasZero as Chosen;` gated site fails closed!
        codec_path.write_text(
            saved_codec + '\n#[cfg(feature = "mutants")]\nfn rogue() { use crate::mutant::Mutant :: PublishAliasZero as Chosen; let _ = crate::mutant::active(Chosen); }\n',
            encoding="utf-8",
        )
        self.assertIsNone(review_hashes.DigestIndex(self.root).mutant_digest(c2))
        codec_path.write_text(saved_codec, encoding="utf-8")

        # 3. Redirecting a [[test]] target in Cargo.toml fails closed.
        crate_toml = self.root / "mqttiumd/crates/mqttiumd/Cargo.toml"
        saved_crate_toml = crate_toml.read_text(encoding="utf-8")
        pw_c = next(c for c in self.claims if c["witness"]["file"].endswith("pending_wire.rs"))
        self.assertIsNotNone(review_hashes.DigestIndex(self.root).witness_digest(pw_c))
        crate_toml.write_text(
            saved_crate_toml + '\n[[test]]\nname = "pending_wire"\npath = "tests/other.rs"\n',
            encoding="utf-8",
        )
        self.assertIsNone(review_hashes.DigestIndex(self.root).witness_digest(pw_c))
        crate_toml.write_text(saved_crate_toml, encoding="utf-8")

        # 4. Dirty rust-toolchain.toml fails `--receipts` check.
        directory = self.receipt_dir()
        tc_path = self.root / "mqttiumd/rust-toolchain.toml"
        saved_tc = tc_path.read_text(encoding="utf-8")
        tc_path.write_text(saved_tc + "\n# edited\n", encoding="utf-8")
        self.assertTrue(any("uncommitted changes" in e for e in self.errors(directory)))
        tc_path.write_text(saved_tc, encoding="utf-8")

        # 5. Raw #[path = r"real.rs"], dual include_str!/include!, and unused external fn excluded.
        scratch = Path(tempfile.mkdtemp())
        try:
            tests_dir = scratch / "mqttiumd/crates/demo/tests"
            tests_dir.mkdir(parents=True)
            (tests_dir / "support.rs").write_text("pub fn decoy() {}\n")
            (tests_dir / "real.rs").write_text(
                'pub fn used() { assert!(true, "conformance-assert: ok"); }\n'
                'pub fn unused_ext() { assert!(false, "conformance-assert: bogus"); }\n'
            )
            (tests_dir / "expected.txt").write_text("alpha\n")
            (tests_dir / "inc.rs").write_text('pub const EXP: &str = include_str!("expected.txt");\n')
            (tests_dir / "w.rs").write_text(
                '#[path = r"real.rs"]\nmod support;\n'
                'const RAW_INC: &str = include_str!("inc.rs");\n'
                'include!("inc.rs");\n'
                '#[test]\nfn t() { let _ = (RAW_INC, EXP); support::used(); }\n'
            )
            c = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "file": "mqttiumd/crates/demo/tests/w.rs", "test": "t", "target": "w", "path": "t"},
                "mutant": {"diff": "m.mutant"},
            }
            d0 = review_hashes.DigestIndex(scratch).witness_digest(c)
            self.assertIsNotNone(d0)
            # Editing real.rs changes digest; editing decoy support.rs does not.
            (tests_dir / "support.rs").write_text("pub fn decoy() { /* ignored */ }\n")
            self.assertEqual(review_hashes.DigestIndex(scratch).witness_digest(c), d0)
            (tests_dir / "real.rs").write_text(
                'pub fn used() { assert!(1 == 1, "conformance-assert: ok"); }\n'
                'pub fn unused_ext() { assert!(false, "conformance-assert: bogus"); }\n'
            )
            d1 = review_hashes.DigestIndex(scratch).witness_digest(c)
            self.assertNotEqual(d1, d0)
            # Editing expected.txt (nested inside include!("inc.rs") after include_str!("inc.rs")) changes digest!
            (tests_dir / "expected.txt").write_text("beta\n")
            self.assertNotEqual(review_hashes.DigestIndex(scratch).witness_digest(c), d1)
            # Reachable text excludes `unused_ext` from real.rs.
            reachable = review_hashes.DigestIndex(scratch).witness_reachable_text(c)
            self.assertIn("conformance-assert: ok", reachable)
            self.assertNotIn("conformance-assert: bogus", reachable)
        finally:
            shutil.rmtree(scratch, ignore_errors=True)

    def test_review_hashes_r4_hardening(self):
        """Regression tests for AUDIT-CONSOLIDATION (C3-R4): library mod-chain
        verification, non-Rust rejection, omitted-target parity, wire `_records`
        prelude helper binding, `else` arm `if`-condition binding, commented
        `#[cfg(...)]`, `#[cfg_attr(..., path = ...)]`, namespace-scoped
        reachability, long `pub(in ...)` visibility, and content-keyed cache."""
        import os  # noqa: PLC0415
        import review_hashes  # noqa: PLC0415

        # 1. Redirecting `owner.rs`'s `mod tests;` with `#[path = "fake.rs"]`
        #    invalidates library witnesses on `owner/tests.rs` (fail closed).
        owner_claim = next(
            c for c in self.claims
            if c["witness"]["kind"] == "native"
            and c["witness"].get("target") == "lib"
            and c["witness"]["file"].endswith("owner/tests.rs")
        )
        self.assertIsNotNone(review_hashes.DigestIndex(self.root).witness_digest(owner_claim))
        owner_rs = self.root / "mqttiumd/crates/mqttiumd-core/src/owner.rs"
        saved_owner = owner_rs.read_text(encoding="utf-8")
        fake_rs = self.root / "mqttiumd/crates/mqttiumd-core/src/owner/fake.rs"
        fake_rs.write_text("// redirected\n", encoding="utf-8")
        owner_rs.write_text(
            saved_owner.replace("mod tests;", '#[path = "owner/fake.rs"]\nmod tests;', 1),
            encoding="utf-8",
        )
        try:
            self.assertIsNone(review_hashes.DigestIndex(self.root).witness_digest(owner_claim))
        finally:
            owner_rs.write_text(saved_owner, encoding="utf-8")
            fake_rs.unlink(missing_ok=True)

        # 2. Non-Rust native witness fails closed, and omitted target on tests/*.rs
        #    resolves as `--lib` (matching run.py) and fails closed.
        non_rust = copy.deepcopy(owner_claim)
        non_rust["witness"]["file"] = "mqttiumd/crates/mqttiumd/Cargo.toml"
        self.assertIsNone(review_hashes.DigestIndex(self.root).witness_digest(non_rust))
        int_claim = next(
            c for c in self.claims
            if c["witness"]["kind"] == "native" and c["witness"].get("target") == "pending_wire"
        )
        no_target = copy.deepcopy(int_claim)
        no_target["witness"].pop("target", None)
        self.assertIsNone(review_hashes.DigestIndex(self.root).witness_digest(no_target))

        # 3. Editing `_records` in wire_witness.py changes every wire witness digest.
        wire_claim = next(c for c in self.claims if c["witness"]["kind"] == "wire" and "reviewed" in c)
        ww_path = self.root / "mqttiumd/conformance/wire_witness.py"
        saved_ww = ww_path.read_text(encoding="utf-8")
        wd0 = review_hashes.DigestIndex(self.root).witness_digest(wire_claim)
        self.assertIsNotNone(wd0)
        self.assertIn("def _records(transcript) -> dict:", saved_ww)
        ww_path.write_text(
            saved_ww.replace(
                'return {record["mark"]: record for record in transcript if "mark" in record}',
                'return {record["mark"]: {"got": record.get("got", [])[:1]} for record in transcript if "mark" in record}',
                1,
            ),
            encoding="utf-8",
        )
        try:
            self.assertNotEqual(review_hashes.DigestIndex(self.root).witness_digest(wire_claim), wd0)
        finally:
            ww_path.write_text(saved_ww, encoding="utf-8")

        # 4–9. Synthetic crate checks: `else` arm `if`-condition, commented cfg,
        #      `cfg_attr(..., path = ...)`, namespace-scoped reachability, long
        #      `pub(in ...)` qualifier, and equal-length same-mtime cache.
        scratch = Path(tempfile.mkdtemp())
        try:
            src_dir = scratch / "mqttiumd/crates/mqttiumd/src"
            src_dir.mkdir(parents=True)
            mutant_rs = src_dir / "mutant.rs"
            mutant_v1 = (
                'pub const VARIABLE: &str = "V";\n'
                'macro_rules! mutants { ($($v:ident => $n:literal, $d:literal;)*) => { pub enum Mutant { $($v,)* } } }\n'
                'mutants! { Foo => "foo-a", "d"; }\n'
                'pub fn named(_: &str) -> Option<Mutant> { None }\n'
                'pub fn selected() -> Option<Mutant> { None }\n'
                'pub fn active(_: Mutant) -> bool { false }\n'
                'pub fn any_of(_: &[Mutant]) -> bool { false }\n'
            )
            mutant_rs.write_text(mutant_v1, encoding="utf-8")
            site_rs = src_dir / "site.rs"
            site_rs.write_text(
                "fn run(mode: u8) {\n"
                "    if mode == 1 {\n"
                "        let _ = 0;\n"
                "    } else {\n"
                '        #[cfg(feature = "mutants")]\n'
                "        if crate::mutant::active(crate::mutant::Mutant::Foo) { return; }\n"
                "    }\n"
                "}\n",
                encoding="utf-8",
            )
            mc = {"version": "5.0", "statement": "MQTT-1.0.0-1", "assertion": "ok", "mutant": {"runtime": "foo-a"}}
            md0 = review_hashes.DigestIndex(scratch).mutant_digest(mc)
            self.assertIsNotNone(md0)
            # 4. Changing `if mode == 1` to `if mode == 2` ahead of `else` changes mutant digest.
            site_rs.write_text(site_rs.read_text(encoding="utf-8").replace("mode == 1", "mode == 2"), encoding="utf-8")
            md1 = review_hashes.DigestIndex(scratch).mutant_digest(mc)
            self.assertNotEqual(md1, md0)
            # 5. Adding a second site gated with `#[cfg(feature /* explanation */ = "mutants")]` changes digest.
            site_rs.write_text(
                site_rs.read_text(encoding="utf-8")
                + 'fn extra() {\n    #[cfg(feature /* explanation */ = "mutants")]\n'
                + "    if crate::mutant::active(crate::mutant::Mutant::Foo) { let _ = 1; }\n}\n",
                encoding="utf-8",
            )
            md2 = review_hashes.DigestIndex(scratch).mutant_digest(mc)
            self.assertNotEqual(md2, md1)
            # 6. Long `pub(in crate::...)` (> 64 chars) preserves preceding `#[cfg(...)]` attribute stack.
            long_vis = "pub(in crate::" + "::".join(["very_long_segment"] * 6) + ")"
            site_rs.write_text(
                f'#[cfg(target_os = "linux")]\n{long_vis} fn helper() -> bool {{ true }}\n'
                'fn run2() { #[cfg(feature = "mutants")] if crate::mutant::active(crate::mutant::Mutant::Foo) { let _ = helper(); } }\n',
                encoding="utf-8",
            )
            site_txt = site_rs.read_text(encoding="utf-8")
            site_masked = review_hashes.mask_rust(site_txt)
            attrs = review_hashes._extract_attributes(site_txt, site_masked)
            items = review_hashes._extract_items_with_attrs(site_txt, site_masked, attrs, [])
            self.assertIn('#[cfg(target_os = "linux")]', items["helper"][0][0])

            # 7. Equal-length same-mtime swap of mutant.rs does not serve stale names.
            self.assertEqual(review_hashes.runtime_mutant_names(scratch), {"foo-a"})
            st = mutant_rs.stat()
            mutant_v2 = mutant_v1.replace("foo-a", "foo-b")
            self.assertEqual(len(mutant_v1), len(mutant_v2))
            mutant_rs.write_text(mutant_v2, encoding="utf-8")
            os.utime(mutant_rs, ns=(st.st_atime_ns, st.st_mtime_ns))
            self.assertEqual(review_hashes.runtime_mutant_names(scratch), {"foo-b"})

            # 8. `#[cfg_attr(target_os = "linux", path = "real.rs")] mod support;` fails closed.
            tdir = scratch / "mqttiumd/crates/demo/tests"
            tdir.mkdir(parents=True)
            (tdir / "support.rs").write_text("pub fn f() {}\n", encoding="utf-8")
            (tdir / "real.rs").write_text("pub fn f() {}\n", encoding="utf-8")
            (tdir / "cfgpath.rs").write_text(
                '#[cfg_attr(target_os = "linux", path = "real.rs")]\nmod support;\n'
                '#[test]\nfn t() { support::f(); }\n',
                encoding="utf-8",
            )
            cc = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "file": "mqttiumd/crates/demo/tests/cfgpath.rs", "test": "t", "target": "cfgpath", "path": "t"},
                "mutant": {"diff": "m.mutant"},
            }
            self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(cc))

            # 9. Namespace-scoped reachability: `a::check()` must NOT admit marker in uncalled `b::check()`.
            (tdir / "a.rs").write_text("pub fn check() { assert!(true); }\n", encoding="utf-8")
            (tdir / "b.rs").write_text('pub fn check() { assert!(false, "conformance-assert: ok"); }\n', encoding="utf-8")
            (tdir / "ns.rs").write_text(
                "mod a;\nmod b;\n#[test]\nfn t() { a::check(); }\n",
                encoding="utf-8",
            )
            nc = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "file": "mqttiumd/crates/demo/tests/ns.rs", "test": "t", "target": "ns", "path": "t"},
                "mutant": {"diff": "m.mutant"},
            }
            reachable = review_hashes.DigestIndex(scratch).witness_reachable_text(nc)
            self.assertIsNotNone(reachable)
            self.assertNotIn("conformance-assert: ok", reachable)
            # And inline `mod a` / `mod b`:
            (tdir / "inline_ns.rs").write_text(
                'mod a { pub fn check() { assert!(true); } }\n'
                'mod b { pub fn check() { assert!(false, "conformance-assert: ok"); } }\n'
                '#[test]\nfn t() { a::check(); }\n',
                encoding="utf-8",
            )
            inc = copy.deepcopy(nc)
            inc["witness"]["file"] = "mqttiumd/crates/demo/tests/inline_ns.rs"
            inc["witness"]["target"] = "inline_ns"
            reachable2 = review_hashes.DigestIndex(scratch).witness_reachable_text(inc)
            self.assertIsNotNone(reachable2)
            self.assertNotIn("conformance-assert: ok", reachable2)
        finally:
            shutil.rmtree(scratch, ignore_errors=True)

    def test_review_hashes_r5_hardening(self):
        """Regression tests for AUDIT-C3-R5: macro_rules! mod decoy, custom
        [lib] path crate root, `# /*c*/ [...]` and `pub(crate)mod`, transitive
        sibling #[test] through external support module, intervening statements
        before wire check branches, commented `else` arm `if`-condition, lexical
        namespace shadowing, and clean_env on rustc -Vv."""
        import inspect  # noqa: PLC0415
        import review_hashes  # noqa: PLC0415

        # 1. `rustc -Vv` runs under `clean_env()` with `check=True`.
        certify_src = inspect.getsource(run.Gate.certify)
        self.assertIn("clean_env()", certify_src)
        self.assertIn("check=True", certify_src)

        # 2. Inserting a statement right before `if assertion.check == "fits-within":`
        #    changes the digest of a `fits-within` wire claim.
        fits_claim = next(
            c for c in self.claims
            if c["witness"]["kind"] == "wire"
            and c["witness"]["file"].endswith("properties-diagnostics-within-maximum-packet-size-v5.toml")
            and "reviewed" in c
        )
        ww_path = self.root / "mqttiumd/conformance/wire_witness.py"
        saved_ww = ww_path.read_text(encoding="utf-8")
        fd0 = review_hashes.DigestIndex(self.root).witness_digest(fits_claim)
        self.assertIsNotNone(fd0)
        marker_if = '    if assertion.check == "fits-within":'
        self.assertIn(marker_if, saved_ww)
        ww_path.write_text(
            saved_ww.replace(marker_if, '    records = dict(records)\n' + marker_if, 1),
            encoding="utf-8",
        )
        try:
            self.assertNotEqual(review_hashes.DigestIndex(self.root).witness_digest(fits_claim), fd0)
        finally:
            ww_path.write_text(saved_ww, encoding="utf-8")

        scratch = Path(tempfile.mkdtemp())
        try:
            # 3. `mod tests;` inside `macro_rules!` + `include!` fails closed.
            crate_dir = scratch / "mqttiumd/crates/c"
            src_dir = crate_dir / "src"
            src_dir.mkdir(parents=True)
            (crate_dir / "Cargo.toml").write_text(
                '[package]\nname = "c"\nversion = "0.1.0"\nedition = "2024"\n',
                encoding="utf-8",
            )
            (src_dir / "lib.rs").write_text(
                'macro_rules! decoy { () => { mod tests; }; }\n'
                'include!("inc.rs");\n',
                encoding="utf-8",
            )
            (src_dir / "inc.rs").write_text("mod tests;\n", encoding="utf-8")
            (src_dir / "tests.rs").write_text('#[test]\nfn t() { assert!(true, "conformance-assert: ok"); }\n')
            lib_c = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "package": "c", "target": "lib", "file": "mqttiumd/crates/c/src/tests.rs", "test": "t", "path": "tests::t"},
                "mutant": {"diff": "m.mutant"},
            }
            self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(lib_c))
            # Even without `include!`, `mod tests;` ONLY inside `macro_rules!` fails closed.
            (src_dir / "lib.rs").write_text("macro_rules! decoy { () => { mod tests; }; }\n", encoding="utf-8")
            self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(lib_c))

            # 4. `# /*comment*/ [path = "other.rs"] mod tests;` AND `#[path = "other.rs"] pub(crate)mod tests;`
            #    redirect away from `tests.rs` so `tests.rs` fails closed.
            (src_dir / "other.rs").write_text('#[test]\nfn t() { assert!(true, "conformance-assert: ok"); }\n')
            for decl in (
                '# /*comment*/ [path = "other.rs"] mod tests;\n',
                '#[path = "other.rs"] pub(crate)mod tests;\n',
            ):
                (src_dir / "lib.rs").write_text(decl, encoding="utf-8")
                self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(lib_c), decl)

            # 5. `[lib] path = "src/root.rs"` resolves `mod helper;` to `src/helper.rs`, NOT `src/root/helper.rs`.
            (crate_dir / "Cargo.toml").write_text(
                '[package]\nname = "c"\nversion = "0.1.0"\nedition = "2024"\n\n[lib]\npath = "src/root.rs"\n',
                encoding="utf-8",
            )
            (src_dir / "root.rs").write_text("mod helper;\n", encoding="utf-8")
            (src_dir / "helper.rs").write_text('#[test]\nfn t() { assert!(true, "conformance-assert: ok"); }\n')
            (src_dir / "root").mkdir()
            (src_dir / "root" / "helper.rs").write_text('#[test]\nfn t() { assert!(true, "conformance-assert: ok"); }\n')
            good_helper = copy.deepcopy(lib_c)
            good_helper["witness"]["file"] = "mqttiumd/crates/c/src/helper.rs"
            good_helper["witness"]["path"] = "helper::t"
            bad_helper = copy.deepcopy(good_helper)
            bad_helper["witness"]["file"] = "mqttiumd/crates/c/src/root/helper.rs"
            self.assertIsNotNone(review_hashes.DigestIndex(scratch).witness_digest(good_helper))
            self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(bad_helper))

            # 6. `proof -> support::relay -> crate::sibling` (sibling #[test]) is hashed in witness_digest.
            tdir = crate_dir / "tests"
            tdir.mkdir()
            (tdir / "support.rs").write_text("pub fn relay() { crate::sibling(); }\n", encoding="utf-8")
            (tdir / "w.rs").write_text(
                "mod support;\n"
                '#[test]\nfn sibling() { assert!(true, "conformance-assert: ok"); }\n'
                "#[test]\nfn proof() { support::relay(); }\n",
                encoding="utf-8",
            )
            wc = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "package": "c", "target": "w", "file": "mqttiumd/crates/c/tests/w.rs", "test": "proof", "path": "proof"},
                "mutant": {"diff": "m.mutant"},
            }
            wd0 = review_hashes.DigestIndex(scratch).witness_digest(wc)
            self.assertIsNotNone(wd0)
            (tdir / "w.rs").write_text(
                (tdir / "w.rs").read_text(encoding="utf-8").replace("assert!(true,", "assert!(false,"),
                encoding="utf-8",
            )
            self.assertNotEqual(review_hashes.DigestIndex(scratch).witness_digest(wc), wd0)

            # 7. Commented `else`: `if pred() { ... } /* comment */ else { #[cfg(feature = "mutants")] ... }`
            #    still binds `pred()`.
            msrc = scratch / "mqttiumd/crates/mqttiumd/src"
            msrc.mkdir(parents=True)
            (msrc / "mutant.rs").write_text(
                'pub const VARIABLE: &str = "V";\n'
                'macro_rules! mutants { ($($v:ident => $n:literal, $d:literal;)*) => { pub enum Mutant { $($v,)* } } }\n'
                'mutants! { Foo => "foo", "d"; }\n'
                'pub fn named(_: &str) -> Option<Mutant> { None }\n'
                'pub fn selected() -> Option<Mutant> { None }\n'
                'pub fn active(_: Mutant) -> bool { false }\n'
                'pub fn any_of(_: &[Mutant]) -> bool { false }\n',
                encoding="utf-8",
            )
            (msrc / "site.rs").write_text(
                "fn f(x: u8) {\n"
                "    if x == 1 { let _ = 0; } /* normal comment */ else {\n"
                '        #[cfg(feature = "mutants")]\n'
                "        if crate::mutant::active(crate::mutant::Mutant::Foo) { return; }\n"
                "    }\n"
                "}\n",
                encoding="utf-8",
            )
            mc = {"version": "5.0", "statement": "MQTT-1.0.0-1", "assertion": "ok", "mutant": {"runtime": "foo"}}
            md0 = review_hashes.DigestIndex(scratch).mutant_digest(mc)
            self.assertIsNotNone(md0)
            (msrc / "site.rs").write_text(
                (msrc / "site.rs").read_text(encoding="utf-8").replace("x == 1", "x == 2"),
                encoding="utf-8",
            )
            self.assertNotEqual(review_hashes.DigestIndex(scratch).mutant_digest(mc), md0)

            # 8. Lexical namespace shadowing: inside `nested`, `nested::a::check` shadows crate-root `a::check`.
            (tdir / "shadow.rs").write_text(
                'mod a { pub fn check() { assert!(false, "conformance-assert: ok"); } }\n'
                "mod nested {\n"
                "    mod a { pub fn check() { assert!(true); } }\n"
                "    #[test]\n"
                "    fn t() { a::check(); }\n"
                "}\n",
                encoding="utf-8",
            )
            sc = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "package": "c", "target": "shadow", "file": "mqttiumd/crates/c/tests/shadow.rs", "test": "t", "path": "nested::t"},
                "mutant": {"diff": "m.mutant"},
            }
            reachable = review_hashes.DigestIndex(scratch).witness_reachable_text(sc)
            self.assertIsNotNone(reachable)
            self.assertNotIn("conformance-assert: ok", reachable)
        finally:
            shutil.rmtree(scratch, ignore_errors=True)

    def test_review_hashes_r6_hardening(self):
        """Regression tests for AUDIT-C3-R6 findings (function-local mod, DirOwnership,
        macro-decoy + top-level include!, sibling #[cfg(test)] mod helpers, raw attr
        identifiers, duplicate wire evaluator checks, if-let struct patterns, scoped use)."""
        import copy  # noqa: PLC0415
        import review_hashes  # noqa: PLC0415

        scratch = Path(tempfile.mkdtemp())
        try:
            crate_dir = scratch / "mqttiumd/crates/c"
            src_dir = crate_dir / "src"
            tdir = crate_dir / "tests"
            src_dir.mkdir(parents=True)
            tdir.mkdir(parents=True)
            (crate_dir / "Cargo.toml").write_text(
                '[package]\nname = "c"\nversion = "0.1.0"\nedition = "2024"\n',
                encoding="utf-8",
            )

            # 1. Function-local `#[path="actual.rs"] mod fixture;` inside test fn fails closed.
            (tdir / "actual.rs").write_text("pub fn ok() -> bool { true }\n", encoding="utf-8")
            (tdir / "local_mod.rs").write_text(
                "#[test]\nfn proof() {\n"
                '    #[path = "actual.rs"]\n'
                "    mod fixture;\n"
                '    assert!(fixture::ok(), "conformance-assert: ok");\n'
                "}\n",
                encoding="utf-8",
            )
            lc = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "package": "c", "target": "local_mod", "file": "mqttiumd/crates/c/tests/local_mod.rs", "test": "proof", "path": "proof"},
                "mutant": {"diff": "m.mutant"},
            }
            self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(lc))

            # 2. `#[path="alt/renamed.rs"] mod owner;` carries flat DirOwnership: `mod child;`
            #    resolves to `alt/child.rs`, NOT `alt/renamed/child.rs`.
            alt_dir = src_dir / "alt"
            (alt_dir / "renamed").mkdir(parents=True)
            (src_dir / "lib.rs").write_text('#[path = "alt/renamed.rs"]\nmod owner;\n', encoding="utf-8")
            (alt_dir / "renamed.rs").write_text(
                "mod child;\n"
                '#[test]\nfn from_owner() { assert!(child::ok(), "conformance-assert: ok"); }\n',
                encoding="utf-8",
            )
            (alt_dir / "child.rs").write_text(
                "pub fn ok() -> bool { true }\n"
                '#[test]\nfn from_child() { assert!(ok(), "conformance-assert: ok"); }\n',
                encoding="utf-8",
            )
            (alt_dir / "renamed" / "child.rs").write_text(
                '#[test]\nfn from_child() { assert!(true, "conformance-assert: ok"); }\n',
                encoding="utf-8",
            )
            good_child = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "package": "c", "target": "lib", "file": "mqttiumd/crates/c/src/alt/child.rs", "test": "from_child", "path": "owner::child::from_child"},
                "mutant": {"diff": "m.mutant"},
            }
            bad_child = copy.deepcopy(good_child)
            bad_child["witness"]["file"] = "mqttiumd/crates/c/src/alt/renamed/child.rs"
            self.assertIsNotNone(review_hashes.DigestIndex(scratch).witness_digest(good_child))
            self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(bad_child))
            owner_c = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "package": "c", "target": "lib", "file": "mqttiumd/crates/c/src/alt/renamed.rs", "test": "from_owner", "path": "owner::from_owner"},
                "mutant": {"diff": "m.mutant"},
            }
            od0 = review_hashes.DigestIndex(scratch).witness_digest(owner_c)
            self.assertIsNotNone(od0)
            (alt_dir / "child.rs").write_text(
                (alt_dir / "child.rs").read_text(encoding="utf-8").replace("true", "false"),
                encoding="utf-8",
            )
            self.assertNotEqual(review_hashes.DigestIndex(scratch).witness_digest(owner_c), od0)

            # 3. `#[test] fn proof` inside an unused `macro_rules!` `#[cfg(test)] mod inner`
            #    is ignored (fails closed), and a top-level `include!` outside a real
            #    `#[cfg(test)] mod` fails closed too.
            (tdir / "real_inc.rs").write_text(
                '#[cfg(test)] mod inner { #[test] fn proof() { assert!(true, "conformance-assert: ok"); } }\n',
                encoding="utf-8",
            )
            (tdir / "decoy_test.rs").write_text(
                'include!("real_inc.rs");\n'
                'macro_rules! decoy { () => { #[cfg(test)] mod inner { #[test] fn proof() { assert!(true, "conformance-assert: ok"); } } }; }\n',
                encoding="utf-8",
            )
            dc = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "package": "c", "target": "decoy_test", "file": "mqttiumd/crates/c/tests/decoy_test.rs", "test": "proof", "path": "inner::proof"},
                "mutant": {"diff": "m.mutant"},
            }
            self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(dc))
            (tdir / "decoy_test.rs").write_text(
                'include!("real_inc.rs");\n'
                '#[cfg(test)] mod tests { #[test] fn proof() { assert!(true, "conformance-assert: ok"); } }\n',
                encoding="utf-8",
            )
            dc2 = copy.deepcopy(dc)
            dc2["witness"]["path"] = "tests::proof"
            self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(dc2))

            # 4. Sibling `#[cfg(test)] mod fixtures` (both inline and out-of-line)
            #    referenced via `super::fixtures::valid()` is bound in digest and markers.
            (tdir / "ext_fixtures.rs").write_text("pub fn ext_ok() -> bool { true }\n", encoding="utf-8")
            (tdir / "sib_cfg.rs").write_text(
                "pub fn prod() -> usize { 1 }\n"
                "#[cfg(test)]\nmod fixtures {\n"
                '    pub fn valid() -> bool { assert!(true, "conformance-assert: ok"); true }\n'
                "}\n"
                "#[cfg(test)]\nmod ext_fixtures;\n"
                "#[cfg(test)]\nmod tests {\n"
                "    #[test]\n    fn proof() { assert!(super::fixtures::valid() && super::ext_fixtures::ext_ok()); }\n"
                "}\n",
                encoding="utf-8",
            )
            scfg = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "package": "c", "target": "sib_cfg", "file": "mqttiumd/crates/c/tests/sib_cfg.rs", "test": "proof", "path": "tests::proof"},
                "mutant": {"diff": "m.mutant"},
            }
            sd0 = review_hashes.DigestIndex(scratch).witness_digest(scfg)
            self.assertIsNotNone(sd0)
            self.assertIn("conformance-assert: ok", review_hashes.DigestIndex(scratch).witness_reachable_text(scfg) or "")
            (tdir / "sib_cfg.rs").write_text(
                (tdir / "sib_cfg.rs").read_text(encoding="utf-8").replace("assert!(true,", "assert!(false,"),
                encoding="utf-8",
            )
            sd1 = review_hashes.DigestIndex(scratch).witness_digest(scfg)
            self.assertNotEqual(sd1, sd0)
            (tdir / "ext_fixtures.rs").write_text("pub fn ext_ok() -> bool { false }\n", encoding="utf-8")
            self.assertNotEqual(review_hashes.DigestIndex(scratch).witness_digest(scfg), sd1)

            # 5. Raw identifier attribute `#[r#path = "actual_h.rs"] mod helper;` redirects module.
            (src_dir / "lib.rs").write_text('#[r#path = "actual_h.rs"]\nmod helper;\n', encoding="utf-8")
            (src_dir / "helper.rs").write_text('#[test]\nfn t() { assert!(true, "conformance-assert: ok"); }\n', encoding="utf-8")
            (src_dir / "actual_h.rs").write_text('#[test]\nfn t() { assert!(true, "conformance-assert: ok"); }\n', encoding="utf-8")
            raw_bad = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "package": "c", "target": "lib", "file": "mqttiumd/crates/c/src/helper.rs", "test": "t", "path": "helper::t"},
                "mutant": {"diff": "m.mutant"},
            }
            raw_good = copy.deepcopy(raw_bad)
            raw_good["witness"]["file"] = "mqttiumd/crates/c/src/actual_h.rs"
            self.assertIsNone(review_hashes.DigestIndex(scratch).witness_digest(raw_bad))
            self.assertIsNotNone(review_hashes.DigestIndex(scratch).witness_digest(raw_good))

            # 6. Duplicate `assertion.check == "fits-within"` branch in wire.py fails closed.
            dup_wire = (
                "def _evaluate(assertion, frames, ctx):\n"
                '    if assertion.check == "fits-within":\n'
                "        return True\n"
                '    if assertion.check == "fits-within":\n'
                "        return False\n"
            )
            self.assertEqual(review_hashes._extract_wire_evaluator_slices(dup_wire), {})

            # 7. `if let Packet::Publish { qos: 1, .. } = packet { ... } else { ... }`
            #    binds the struct pattern (`qos: 1`) in the controlling condition.
            msrc = scratch / "mqttiumd/crates/mqttiumd/src"
            msrc.mkdir(parents=True)
            (msrc / "mutant.rs").write_text(
                'pub const VARIABLE: &str = "V";\n'
                'macro_rules! mutants { ($($v:ident => $n:literal, $d:literal;)*) => { pub enum Mutant { $($v,)* } } }\n'
                'mutants! { Foo => "foo", "d"; }\n'
                'pub fn named(_: &str) -> Option<Mutant> { None }\n'
                'pub fn selected() -> Option<Mutant> { None }\n'
                'pub fn active(_: Mutant) -> bool { false }\n'
                'pub fn any_of(_: &[Mutant]) -> bool { false }\n',
                encoding="utf-8",
            )
            (msrc / "site.rs").write_text(
                "fn f(packet: Packet) {\n"
                "    if let Packet::Publish { qos: 1, .. } = packet {\n"
                "        let _ = 0;\n"
                "    } else {\n"
                '        #[cfg(feature = "mutants")]\n'
                "        if crate::mutant::active(crate::mutant::Mutant::Foo) { return; }\n"
                "    }\n"
                "}\n",
                encoding="utf-8",
            )
            mc = {"version": "5.0", "statement": "MQTT-1.0.0-1", "assertion": "ok", "mutant": {"runtime": "foo"}}
            md0 = review_hashes.DigestIndex(scratch).mutant_digest(mc)
            self.assertIsNotNone(md0)
            (msrc / "site.rs").write_text(
                (msrc / "site.rs").read_text(encoding="utf-8").replace("qos: 1", "qos: 2"),
                encoding="utf-8",
            )
            self.assertNotEqual(review_hashes.DigestIndex(scratch).mutant_digest(mc), md0)

            # 8. `use a::check;` inside `nested` resolves to `nested::a::check`, and
            #    function-local `use` in a sibling fn does not leak into `t`.
            (tdir / "scoped_use.rs").write_text(
                'mod a { pub fn check() { assert!(false, "conformance-assert: ok"); } }\n'
                "mod nested {\n"
                "    mod a { pub fn check() { assert!(true); } }\n"
                "    use a::check;\n"
                "    #[test]\n"
                "    fn t() { check(); }\n"
                "}\n"
                "mod leak {\n"
                "    fn sibling() { use crate::a::check; check(); }\n"
                "    #[test]\n"
                "    fn t() { check(); }\n"
                "}\n",
                encoding="utf-8",
            )
            u1 = {
                "version": "5.0",
                "statement": "MQTT-1.0.0-1",
                "assertion": "ok",
                "witness": {"kind": "native", "package": "c", "target": "scoped_use", "file": "mqttiumd/crates/c/tests/scoped_use.rs", "test": "t", "path": "nested::t"},
                "mutant": {"diff": "m.mutant"},
            }
            u2 = copy.deepcopy(u1)
            u2["witness"]["path"] = "leak::t"
            self.assertNotIn("conformance-assert: ok", review_hashes.DigestIndex(scratch).witness_reachable_text(u1) or "")
            self.assertNotIn("conformance-assert: ok", review_hashes.DigestIndex(scratch).witness_reachable_text(u2) or "")
        finally:
            shutil.rmtree(scratch, ignore_errors=True)

    def test_an_assertion_citation_on_a_row_that_is_not_certified_is_refused(self):
        register_path = self.root / check.REGISTER
        register = json.loads(register_path.read_text())
        row = next(e for e in register["versions"]["5.0"] if e.get("certification") == "certified")
        del row["certification"]
        register_path.write_text(json.dumps(register))
        self.assertTrue(any("neither certified nor a covered partial row" in e for e in self.errors()))

    def test_a_claim_whose_mutant_touches_a_test_is_refused(self):
        claims_path = self.root / check.CLAIMS
        data = json.loads(claims_path.read_text())
        claim = next(c for c in data["claims"] if "diff" in c["mutant"])
        mutant = self.root / claim["mutant"]["diff"]
        mutant.write_text(mutant.read_text().replace("mqttiumd/crates/mqttiumd-core/src/owner.rs",
                                                     "mqttiumd/crates/mqttiumd-core/src/owner/tests.rs"))
        self.assertTrue(any("is not product source" in e for e in self.errors()))

    def test_a_runtime_mutant_must_exist_and_serve_one_claim(self):
        claims_path = self.root / check.CLAIMS
        data = json.loads(claims_path.read_text())
        runtime = [c for c in data["claims"] if "runtime" in c["mutant"]]
        runtime[0]["mutant"] = {"runtime": "no-such-mutant"}
        claims_path.write_text(json.dumps(data))
        self.assertTrue(any("no runtime mutant 'no-such-mutant'" in e for e in self.errors()))
        runtime[0]["mutant"] = dict(runtime[1]["mutant"])
        claims_path.write_text(json.dumps(data))
        self.assertTrue(any("serves more than one claim" in e for e in self.errors()))
        runtime[0]["mutant"] = {"runtime": "x", "diff": "y"}
        claims_path.write_text(json.dumps(data))
        self.assertTrue(any("a mutant is" in e for e in self.errors()))

    def test_a_claim_for_an_assertion_the_witness_lacks_is_refused(self):
        claims_path = self.root / check.CLAIMS
        data = json.loads(claims_path.read_text())
        data["claims"][0]["assertion"] = "no-such-assertion"
        claims_path.write_text(json.dumps(data))
        self.assertTrue(any("the witness has no assertion no-such-assertion" in e for e in self.errors()))


DEMO_TESTS = "mqttiumd/crates/demo/tests"


def _native_claim(test: str = "target_test", path: str = f"{DEMO_TESTS}/w.rs") -> dict:
    return {
        "version": "5.0",
        "statement": "MQTT-1.0.0-1",
        "assertion": "ok",
        "witness": {"kind": "native", "file": path, "test": test},
        "mutant": {"diff": "mqttiumd/conformance/mutants/m.mutant"},
    }


V5_BASE = (
    "use std::collections::HashMap;\n"
    "\n"
    "/// Shared setup.\n"
    "fn helper<'a>(x: &'a str) -> usize {\n"
    "    // count the bytes\n"
    "    let raw = r#\"// not a comment\"#;\n"
    "    let bytes = b\"/* not a comment\";\n"
    "    let joined = 1 - -1;\n"
    "    let c = 'q';\n"
    "    x.len() + raw.len() + bytes.len() + joined + c as usize\n"
    "}\n"
    "\n"
    "fn other() -> u8 {\n"
    "    7\n"
    "}\n"
    "\n"
    "/// The claimed test.\n"
    "#[test]\n"
    "fn target_test() {\n"
    "    let _ = HashMap::<u8, u8>::new();\n"
    "    assert!(helper(\"// s\") > 0, \"conformance-assert: ok\");\n"
    "    assert_eq!(other(), 7);\n"
    "}\n"
    "\n"
    "/// A sibling nobody calls.\n"
    "#[test]\n"
    "fn unrelated_test() {\n"
    "    assert!(true);\n"
    "}\n"
)


class ReviewDigestV5(unittest.TestCase):
    """The v5 witness digest follows the tokens of the selected witness code:
    comments, prose documentation and spacing that leaves the tokens unchanged
    do not change it; any change of a token, a helper, a selector or a data
    byte does."""

    def setUp(self):
        import review_hashes  # noqa: PLC0415

        self.rh = review_hashes
        self.scratch = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.scratch, ignore_errors=True)
        (self.scratch / DEMO_TESTS).mkdir(parents=True)
        self.witness = self.scratch / DEMO_TESTS / "w.rs"

    def digest(self, text: str, claim: dict | None = None, files: dict | None = None) -> str | None:
        self.witness.write_text(text, encoding="utf-8")
        for name, content in (files or {}).items():
            path = self.scratch / DEMO_TESTS / name
            if isinstance(content, bytes):
                path.write_bytes(content)
            else:
                path.write_text(content, encoding="utf-8")
        return self.rh.DigestIndex(self.scratch).witness_digest(claim or _native_claim())

    def assert_same(self, base: str, *edits: tuple[str, str], files=None, edited_files=None) -> None:
        d0 = self.digest(base, files=files)
        self.assertIsNotNone(d0)
        for old, new in edits:
            self.assertIn(old, base)
            self.assertEqual(self.digest(base.replace(old, new, 1), files=edited_files or files), d0, (old, new))

    def assert_differs(self, base: str, *edits: tuple[str, str], files=None) -> None:
        d0 = self.digest(base, files=files)
        self.assertIsNotNone(d0)
        for old, new in edits:
            self.assertIn(old, base)
            changed = self.digest(base.replace(old, new, 1), files=files)
            self.assertIsNotNone(changed, (old, new))
            self.assertNotEqual(changed, d0, (old, new))

    def test_trivia_and_prose_documentation_do_not_count(self):
        self.assert_same(
            V5_BASE,
            ("// count the bytes", "// count every byte"),
            ("/// Shared setup.", "/// Shared setup, rewritten."),
            ("/// The claimed test.", "/// The claimed test.\n/// A second line."),
            ("/// A sibling nobody calls.", "/** A sibling\n nobody calls. */"),
            ("fn other() -> u8 {", "fn other()->u8{ /* outer /* nested */ still a comment */"),
            ("    7\n", "\n\n        7   \n"),
            ("use std::collections::HashMap;", "//! A module doc.\n/*! A block module doc. */\nuse std::collections::HashMap;"),
            ("fn helper<'a>", "#[doc = \"Shared setup, as an attribute.\"]\nfn helper<'a>"),
            ("#[test]\nfn target_test", "#[test]\n/// Inside the attribute stack.\nfn target_test"),
            ("fn other() -> u8 {", "fn other()\n-> u8 {"),
            ("use std::collections::HashMap;", "#!/usr/bin/env run-cargo-script\nuse std::collections::HashMap;"),
        )

    def test_every_token_counts(self):
        self.assert_differs(
            V5_BASE,
            ("1 - -1", "1 --1"),  # an operator joined
            ("fn other()", "fn another()"),  # an identifier
            ("    7\n", "    8\n"),  # a literal
            ("r#\"// not a comment\"#", "r#\"// not a remark\"#"),  # `//` inside a raw string
            ("b\"/* not a comment\"", "b\"/* not a remark\""),  # `/*` inside a byte string
            ("helper(\"// s\")", "helper(\"// t\")"),  # `//` inside a string
            ("<'a>(x: &'a str)", "<'b>(x: &'b str)"),  # a lifetime
            ("'q'", "'r'"),  # a character
            ("fn other()", "#[cfg(test)]\nfn other()"),  # a cfg
        )

    def test_the_documentation_of_a_macro_definition_does_not_count(self):
        self.assert_same("/// Defines.\nmacro_rules! m { () => {}; }\n" + V5_BASE, ("/// Defines.", "/// Makes."))

    def test_an_assertion_marker_in_a_comment_is_not_an_assertion(self):
        self.witness.write_text(V5_BASE.replace(', "conformance-assert: ok"', "").replace(
            "    assert_eq!(other(), 7);", "    // conformance-assert: ok\n    assert_eq!(other(), 7);"))
        self.assertNotIn("conformance-assert", self.rh.DigestIndex(self.scratch).witness_reachable_text(_native_claim()))
        self.witness.write_text(V5_BASE)
        self.assertIn("conformance-assert: ok",
                      self.rh.DigestIndex(self.scratch).witness_reachable_text(_native_claim()))

    def test_an_unreferenced_sibling_test_does_not_count(self):
        # The sibling test is outside the selection: its tokens and its documentation.
        base = V5_BASE.replace("    assert!(true);\n}\n", "    assert!(true, \"sibling\");\n}\n")
        self.assert_same(base, ("\"sibling\"", "\"another sibling\""), ("/// A sibling nobody calls.", ""))

    def test_reordered_retained_items_count(self):
        helper = V5_BASE[V5_BASE.index("/// Shared setup."):V5_BASE.index("fn other()")]
        other = V5_BASE[V5_BASE.index("fn other()"):V5_BASE.index("/// The claimed test.")]
        swapped = V5_BASE.replace(helper + other, other + helper)
        self.assertNotEqual(swapped, V5_BASE)
        d0, d1 = self.digest(V5_BASE), self.digest(swapped)
        self.assertIsNotNone(d1)
        self.assertNotEqual(d0, d1)

    def test_helpers_paths_and_data_bytes_count(self):
        base = (
            "#[path = \"support_a.rs\"]\n"
            "mod support;\n"
            "const DATA: &str = include_str!(\"data.txt\");\n"
            "#[test]\n"
            "fn target_test() { support::check(DATA); }\n"
        )
        helper = "pub fn check(d: &str) {\n    // a helper comment\n    assert!(!d.is_empty(), \"conformance-assert: ok\");\n}\n"
        files = {"support_a.rs": helper, "support_b.rs": helper, "data.txt": "// a line of data\n"}
        d0 = self.digest(base, files=files)
        self.assertIsNotNone(d0)
        # A comment of a Rust helper does not count; its tokens do.
        self.assertEqual(self.digest(base, files={**files, "support_a.rs": helper.replace("a helper", "the helper")}), d0)
        self.assertNotEqual(self.digest(base, files={**files, "support_a.rs": helper.replace("!d", "d")}), d0)
        # Data read by the witness is bound byte for byte, even what looks like a comment.
        self.assertNotEqual(self.digest(base, files={**files, "data.txt": "// a line of data \n"}), d0)
        self.assertNotEqual(self.digest(base, files={**files, "data.txt": b"// a line of data\r\n"}), d0)
        # The path of a module counts even when both files hold the same code.
        self.assertNotEqual(self.digest(base.replace("support_a.rs", "support_b.rs"), files=files), d0)

    def test_a_dual_role_path_is_bound_in_both_roles(self):
        base = (
            "include!(\"shared.rs\");\n"
            "const SHARED: &str = include_str!(\"shared.rs\");\n"
            "#[test]\n"
            "fn target_test() { assert!(shared() == SHARED.len(), \"conformance-assert: ok\"); }\n"
        )
        shared = "// read as code and as data\nfn shared() -> usize { 1 }\n"
        d0 = self.digest(base, files={"shared.rs": shared})
        self.assertIsNotNone(d0)
        # As data, a comment of the file is a byte like any other.
        self.assertNotEqual(self.digest(base, files={"shared.rs": shared.replace("read", "used")}), d0)
        only_code = base.replace("const SHARED: &str = include_str!(\"shared.rs\");\n", "const SHARED: &str = \"\";\n")
        d1 = self.digest(only_code, files={"shared.rs": shared})
        self.assertEqual(self.digest(only_code, files={"shared.rs": shared.replace("read", "used")}), d1)

    def test_documentation_a_macro_can_see_counts(self):
        cases = (
            # inside macro_rules!
            ("macro_rules! m {\n    () => {\n        /// in a macro\n        fn made() {}\n    };\n}\nm!();\n",
             "in a macro"),
            # macro invocation input
            ("m2! {\n    /// macro input\n    fn made2() {}\n}\n", "macro input"),
            # under a derive
            ("#[derive(Debug)]\n/// derived\nstruct S {\n    /// a field\n    f: u8,\n}\n", "a field"),
            ("#[derive(Debug)]\n/// derived\nstruct T;\n", "derived"),
            # under an attribute that may be a macro
            ("#[some::attribute]\n/// under an attribute macro\nfn wrapped() {}\n", "under an attribute macro"),
            ("#[some_attribute]\nmod m3 {\n    /// inside a wrapped module\n    fn inner() {}\n}\n",
             "inside a wrapped module"),
            # cfg_attr, doc(hidden) and computed documentation
            ("#[cfg_attr(test, doc = \"conditional\")]\nfn conditional() {}\n", "conditional"),
            ("#[cfg_attr(test, allow(dead_code))]\n/// under cfg_attr\nfn under() {}\n", "under cfg_attr"),
            ("#[doc(hidden)]\nfn hidden() {}\n", "hidden)]"),
            ("#[doc = concat!(\"computed\")]\nfn computed() {}\n", "computed"),
            # a documented macro invocation
            ("/// on an invocation\nm4!();\n", "on an invocation"),
        )
        for extra, word in cases:
            base = extra + "#[test]\nfn target_test() { assert!(true, \"conformance-assert: ok\"); }\n"
            replacement = "inline)]" if word == "hidden)]" else word.upper()
            with self.subTest(extra=extra):
                self.assert_differs(base, (word, replacement))

    def test_a_file_named_under_an_attribute_that_may_be_a_macro_is_refused(self):
        test = "#[test]\nfn target_test() { assert!(true, \"conformance-assert: ok\"); }\n"
        files = {"helper.rs": "/// Prose.\npub fn h() {}\n"}
        named, included = "#[path = \"helper.rs\"]\nmod helper;\n", "include!(\"helper.rs\");\n"
        for extra in (named, included, "#![cfg_attr(test, allow(dead_code))]\n" + named):
            self.assertIsNotNone(self.digest(extra + test, files=files), extra)
        for extra in ("#[some::attribute]\n" + named, "#[some::attribute]\n" + included,
                      "#[some::attribute]\nmod m {\n    " + included + "}\n"):
            self.assertIsNone(self.digest(extra + test, files=files), extra)

    def test_a_built_in_attribute_whose_name_is_bound_to_something_else_is_refused(self):
        test = "#[test]\nfn target_test() { assert!(true, \"conformance-assert: ok\"); }\n"
        for binding, attribute in (("use some::reader as inline;", "inline"), ("use some::{a, cold};", "cold"),
                                   ("mod clippy { pub use some::reader as all; }", "clippy::all"),
                                   ("macro_rules! cold { () => {}; }", "cold"),
                                   ("extern crate reader as rustfmt;", "rustfmt::skip")):
            documented = f"#[{attribute}]\n/// Prose.\nfn documented() {{}}\n" + test
            self.assertIsNotNone(self.digest(documented), attribute)
            self.assertIsNotNone(self.digest(binding + "\n" + test), binding)
            self.assertIsNone(self.digest(binding + "\n" + documented), binding)

    def test_an_assertion_marker_in_documentation_that_does_not_count_is_not_an_assertion(self):
        for prose in ("#[doc = \"conformance-assert: ok\"]", "#[doc = r#\"conformance-assert: ok\"#]"):
            text = V5_BASE.replace(', "conformance-assert: ok"', "").replace("/// The claimed test.", prose)
            self.assertIn(prose, text)
            self.assertIsNotNone(self.digest(text))
            self.assertNotIn("conformance-assert",
                             self.rh.DigestIndex(self.scratch).witness_reachable_text(_native_claim()))

    def test_malformed_input_fails_closed(self):
        for bad in (
            V5_BASE.replace("let c = 'q';", "let c = 'q;"),  # a lexer error
            V5_BASE.replace("x.len() +", "x.len() + +"),  # not Rust
            V5_BASE.replace("    let joined", "    #[some::macro_attribute]\n    let joined"),  # unfollowed reach
        ):
            self.assertIsNone(self.digest(bad))
        # An included file that is neither Rust items nor one expression.
        base = "include!(\"frag.rs\");\n#[test]\nfn target_test() { assert!(true, \"conformance-assert: ok\"); }\n"
        self.assertIsNotNone(self.digest(base, files={"frag.rs": "fn f() {}\n"}))
        self.assertIsNone(self.digest(base, files={"frag.rs": "fn f( {}\n"}))
        expression = "#[test]\nfn target_test() { let v = include!(\"expr.rs\"); assert!(v, \"conformance-assert: ok\"); }\n"
        self.assertIsNotNone(self.digest(expression, files={"expr.rs": "// a comment\n1 == 1\n"}))
        self.assertEqual(
            self.digest(expression, files={"expr.rs": "// another comment\n1 == 1\n"}),
            self.digest(expression, files={"expr.rs": "// a comment\n1 == 1\n"}),
        )

    def test_the_wire_digest_follows_typed_toml_values(self):
        witnesses = self.scratch / "mqttiumd/conformance/witnesses"
        witnesses.mkdir(parents=True)
        shutil.copy(HERE / "wire_witness.py", self.scratch / "mqttiumd/conformance/wire_witness.py")
        toml = witnesses / "w.toml"
        claim = {"version": "5.0", "statement": "MQTT-3.3.2-11", "assertion": "within",
                 "witness": {"kind": "wire", "file": "mqttiumd/conformance/witnesses/w.toml",
                             "scenario": "properties/gate-selftest-v5"},
                 "mutant": {"diff": "mqttiumd/conformance/mutants/m.mutant"}}

        def digest(text):
            toml.write_text(text, encoding="utf-8")
            return self.rh.DigestIndex(self.scratch).witness_digest(claim)

        d0 = digest(GOOD)
        self.assertIsNotNone(d0)
        self.assertEqual(digest("# a comment\n" + GOOD.replace('doc = "A', 'doc   =   "A')), d0)
        self.assertNotEqual(digest(GOOD.replace('"A selftest witness."', '"A selftest witness!"')), d0)
        self.assertNotEqual(digest(GOOD.replace('payload = "a"', 'payload = "b"')), d0)
        self.assertNotEqual(digest(GOOD.replace("qos = 0", "qos = 1")), d0)
        self.assertNotEqual(digest(GOOD.replace('do = "connect"\nconn = "p"\nclient_id = "p"',
                                                'conn = "p"\ndo = "connect"\nclient_id = "p"')), d0)
        self.assertIsNone(digest(GOOD.replace("qos = 0", "qos = 0.5")))
        self.assertIsNone(digest(GOOD + "when = 1979-05-27\n"))
        # The evaluator is bound as it is written.
        evaluator = self.scratch / "mqttiumd/conformance/wire_witness.py"
        evaluator.write_text(evaluator.read_text(encoding="utf-8").replace(
            "def evaluate(", "# a comment above the judge\ndef evaluate(", 1), encoding="utf-8")
        self.assertEqual(digest(GOOD), d0)  # a comment outside the selected slice
        source = evaluator.read_text(encoding="utf-8")
        judge = source.index("def evaluate(")
        body = source.index(":\n", judge) + 2
        first = source.index("\n    if ", body) + 1
        changed = source[:first] + "    if transcript is None:\n        return None\n" + source[first:]
        evaluator.write_text(changed, encoding="utf-8")
        self.assertNotEqual(digest(GOOD), d0)

    def test_a_witness_kind_without_a_rule_has_no_digest(self):
        claim = _native_claim()
        claim["witness"]["kind"] = "shell"
        self.assertIsNone(self.digest(V5_BASE, claim=claim))

    def test_a_missing_or_foreign_tokeniser_is_refused_not_bypassed(self):
        tokeniser = self.rh._Tokeniser()
        saved = os.environ.get("MQTTIUMD_REVIEW_TOKENS")
        os.environ["MQTTIUMD_REVIEW_TOKENS"] = str(self.scratch / "no-such-binary")
        try:
            with self.assertRaises(self.rh.ReviewTokensUnavailable):
                tokeniser.tokens("fn f() {}", "source")
            fake = self.scratch / "fake-tokeniser"
            fake.write_text("#!/bin/sh\nwhile read line; do echo '{\"ok\": true, \"source\": \"0\"}'; done\n")
            fake.chmod(0o755)
            os.environ["MQTTIUMD_REVIEW_TOKENS"] = str(fake)
            with self.assertRaises(self.rh.ReviewTokensUnavailable):
                tokeniser.tokens("fn f() {}", "source")
            # The right source, built with another lock file.
            tokeniser.close()
            source = self.rh.sha256_bytes((HERE.parents[1] / self.rh.TOKENS_SOURCE).read_bytes())
            fake.write_text("#!/bin/sh\nwhile read line; do "
                            f"echo '{{\"ok\": true, \"source\": \"{source}\", \"lock\": \"0\"}}'; done\n")
            with self.assertRaises(self.rh.ReviewTokensUnavailable):
                tokeniser.tokens("fn f() {}", "source")
        finally:
            tokeniser.close()
            if saved is None:
                os.environ.pop("MQTTIUMD_REVIEW_TOKENS", None)
            else:
                os.environ["MQTTIUMD_REVIEW_TOKENS"] = saved

    def test_the_credentials_doc_comment_edit_keeps_its_six_records(self):
        """The edit that motivated v5: one sentence of the documentation of a
        test of `credentials_wire.rs` leaves the six records on the other
        tests of that file reviewed; a token of a bound test does not."""
        real = HERE.parents[1]
        crate = "mqttiumd/crates/mqttiumd"
        (self.scratch / crate).mkdir(parents=True)
        shutil.copy(real / crate / "Cargo.toml", self.scratch / crate / "Cargo.toml")
        shutil.copytree(real / crate / "tests", self.scratch / crate / "tests")
        claims = [c for c in json.loads((HERE / "claims.json").read_text(encoding="utf-8"))["claims"]
                  if c["witness"].get("file") == f"{crate}/tests/credentials_wire.rs"]
        self.assertEqual(
            sorted((c["version"], c["statement"]) for c in claims),
            [("3.1.1", "MQTT-3.1.2-19"), ("3.1.1", "MQTT-3.1.2-21"), ("3.1.1", "MQTT-3.1.3-11"),
             ("5.0", "MQTT-3.1.2-17"), ("5.0", "MQTT-3.1.2-19"), ("5.0", "MQTT-3.1.3-12")],
        )
        path = self.scratch / crate / "tests/credentials_wire.rs"
        saved = path.read_text(encoding="utf-8")

        def digests(text):
            path.write_text(text, encoding="utf-8")
            index = self.rh.DigestIndex(self.scratch)
            return [index.witness_digest(c) for c in claims]

        before = digests(saved)
        self.assertNotIn(None, before)
        sentence = "/// 64 costly bad CONNECTs, each closed after 100 ms, from many addresses:"
        self.assertIn(sentence, saved)
        self.assertEqual(digests(saved.replace(sentence, "/// Sixty-four costly bad CONNECTs, each closed "
                                                        "after 100 ms, from many addresses:")), before)
        flood = "fn a_flood_of_costly_connects_does_not_starve_a_good_one() {"
        self.assertIn(flood, saved)
        # No record binds that test's own body: it is another test's.
        self.assertEqual(digests(saved.replace(flood, flood + " let _ = 0;")), before)
        # One token of a bound test changes the records that bind it, and only them.
        bound = claims[0]["witness"]["test"]
        signature = f"fn {bound}() {{"
        self.assertIn(signature, saved)
        after = digests(saved.replace(signature, signature + " let _ = 0;", 1))
        changed = [c["witness"]["test"] for c, a, b in zip(claims, before, after) if a != b]
        self.assertEqual(changed, [c["witness"]["test"] for c in claims if c["witness"]["test"] == bound])


class ReviewMigration(unittest.TestCase):
    """The ledger that carries reviews from v4 to v5: regenerated from the
    base and history, it refuses forged old digests, a changed selector, a
    missing or repeated row and a purported review at or before the base
    that it does not carry."""

    def setUp(self):
        import review_hashes  # noqa: PLC0415

        self.rh = review_hashes
        self.root = Path(tempfile.mkdtemp()) / "repo"
        self.addCleanup(shutil.rmtree, self.root.parent, ignore_errors=True)
        (self.root / DEMO_TESTS).mkdir(parents=True)
        (self.root / "mqttiumd/conformance/mutants").mkdir(parents=True)
        (self.root / DEMO_TESTS / "w.rs").write_text(V5_BASE, encoding="utf-8")
        (self.root / DEMO_TESTS / "x.rs").write_text(V5_BASE.replace("target_test", "other_test"),
                                                     encoding="utf-8")
        (self.root / "mqttiumd/conformance/mutants/m.mutant").write_text("diff\n", encoding="utf-8")
        self.claims = [_native_claim(), _native_claim("other_test", f"{DEMO_TESTS}/x.rs")]
        self.claims[1]["mutant"] = {"diff": "mqttiumd/conformance/mutants/m.mutant"}
        self.claims[1]["statement"] = "MQTT-1.0.0-2"
        self.git("init", "-q")
        self.write_claims("mqttiumd-conformance-claims/2")
        self.reviewed_at = self.commit("witnesses")
        # The base: the first claim reviewed under v4 at the commit above.
        v4 = self.rh.DigestIndex(self.root, scheme="v4")
        w, m = v4.for_claim(self.claims[0])
        self.claims[0]["reviewed"] = {"by": "a reader", "at": self.reviewed_at, "witness": w, "mutant": m}
        self.write_claims("mqttiumd-conformance-claims/2")
        self.base = self.commit("base")
        self.saved_base = check.MIGRATION_BASE
        check.MIGRATION_BASE = self.base
        self.addCleanup(setattr, check, "MIGRATION_BASE", self.saved_base)

    def git(self, *args) -> str:
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=self.root,
                              check=True, capture_output=True, text=True).stdout.strip()

    def commit(self, message: str) -> str:
        self.git("add", "-A")
        self.git("commit", "-qm", message)
        return self.git("rev-parse", "HEAD")

    def write_claims(self, schema: str) -> None:
        (self.root / check.CLAIMS).write_text(json.dumps({"schema": schema, "claims": self.claims}, indent=2) + "\n",
                                              encoding="utf-8")

    def history(self):
        return check.History(self.root, self.rh)

    def errors(self) -> tuple[list[str], dict | None]:
        errors: list[str] = []
        ledger = check.check_migration(self.history(), errors)
        return errors, ledger

    def migrate(self) -> None:
        with open(self.root / "out.txt", "w", encoding="utf-8") as quiet:
            self.assertEqual(check.write_migration(self.root, out=quiet), 0)
        (self.root / "out.txt").unlink()

    def test_the_migration_carries_a_review_and_regenerates(self):
        self.migrate()
        data = json.loads((self.root / check.CLAIMS).read_text(encoding="utf-8"))
        self.assertEqual(data["schema"], check.CLAIMS_SCHEMA)
        ledger = json.loads((self.root / check.MIGRATION).read_text(encoding="utf-8"))
        self.assertEqual(len(ledger["rows"]), 1)
        row = ledger["rows"][0]
        reviewed = data["claims"][0]["reviewed"]
        self.assertEqual((reviewed["by"], reviewed["at"]), ("a reader", self.reviewed_at))
        self.assertEqual((reviewed["witness"], reviewed["mutant"]), (row["new"]["witness"], row["new"]["mutant"]))
        self.assertEqual(row["old"]["witness"], self.claims[0]["reviewed"]["witness"])
        self.assertNotEqual(row["old"]["witness"], row["new"]["witness"])
        errors, carried = self.errors()
        self.assertEqual(errors, [])
        history = self.history()
        key = tuple(row["claim"])
        self.assertEqual(check._carried_review_errors(history, carried, key, data["claims"][0], reviewed), [])
        # Running it again changes nothing.
        before = (self.root / check.CLAIMS).read_text(encoding="utf-8")
        self.migrate()
        self.assertEqual((self.root / check.CLAIMS).read_text(encoding="utf-8"), before)

    def test_a_forged_missing_or_repeated_row_is_refused(self):
        self.migrate()
        path = self.root / check.MIGRATION
        saved = path.read_text(encoding="utf-8")
        ledger = json.loads(saved)
        ledger["rows"][0]["old"]["witness"] = "0" * 64
        path.write_text(json.dumps(ledger), encoding="utf-8")
        self.assertTrue(any("is not the ledger" in e for e in self.errors()[0]))
        ledger = json.loads(saved)
        ledger["rows"].append(ledger["rows"][0])
        path.write_text(json.dumps(ledger), encoding="utf-8")
        self.assertTrue(any("is not the ledger" in e for e in self.errors()[0]))
        ledger["rows"] = []
        path.write_text(json.dumps(ledger), encoding="utf-8")
        self.assertTrue(any("is not the ledger" in e for e in self.errors()[0]))
        path.unlink()
        self.assertTrue(any("is missing" in e for e in self.errors()[0]))

    def test_forged_stored_digests_at_the_base_abort_the_migration(self):
        self.claims[0]["reviewed"]["witness"] = "0" * 64
        self.write_claims("mqttiumd-conformance-claims/2")
        check.MIGRATION_BASE = self.commit("a forged base")
        with self.assertRaises(check.Refused) as refused:
            self.migrate()
        self.assertTrue(any("are not what v4 computes" in e for e in refused.exception.errors))
        self.assertFalse((self.root / check.MIGRATION).exists())

    def test_a_witness_edited_between_review_and_base_aborts_the_migration(self):
        # The stored pair no longer holds at the base: the review was stale there.
        (self.root / DEMO_TESTS / "w.rs").write_text(V5_BASE.replace("    7\n", "    8\n"), encoding="utf-8")
        check.MIGRATION_BASE = self.commit("an edit after the review")
        with self.assertRaises(check.Refused) as refused:
            self.migrate()
        self.assertTrue(any("not what v4 computes at " + check.MIGRATION_BASE in e
                            for e in refused.exception.errors))

    def test_carried_reviews_hold_the_mapped_pair_and_their_selector(self):
        self.migrate()
        errors, ledger = self.errors()
        self.assertEqual(errors, [])
        history = self.history()
        data = json.loads((self.root / check.CLAIMS).read_text(encoding="utf-8"))
        claim = data["claims"][0]
        key = (claim["version"], claim["statement"], check.claim_witness(claim), claim["assertion"])
        reviewed = dict(claim["reviewed"])
        # The old v4 pair, kept under a carried review: refused.
        old = ledger[key]["old"]
        forged = {**reviewed, "witness": old["witness"]}
        self.assertTrue(any("maps it to" in p for p in check._carried_review_errors(history, ledger, key, claim, forged)))
        # Another reader or another revision: not the carried review.
        for other in ({**reviewed, "by": "someone else"}, {**reviewed, "at": self.base}):
            self.assertTrue(any("has no entry" in p for p in check._carried_review_errors(history, ledger, key, claim,
                                                                                          other)))
        # A changed selector.
        changed = copy.deepcopy(claim)
        changed["witness"]["path"] = "target_test"
        self.assertTrue(any("selector" in p for p in check._carried_review_errors(history, ledger, key, changed,
                                                                                  reviewed)))
        # A purported new review, recorded at or before the base, of a claim the ledger does not carry.
        second = data["claims"][1]
        second_key = (second["version"], second["statement"], check.claim_witness(second), second["assertion"])
        w, m = self.rh.DigestIndex(self.root).for_claim(second)
        purported = {"by": "a reader", "at": self.reviewed_at, "witness": w, "mutant": m}
        self.assertTrue(any("has no entry" in p for p in check._carried_review_errors(history, ledger, second_key,
                                                                                      second, purported)))
        # A review after the base is a new review: v5 directly, no ledger entry.
        (self.root / "later.txt").write_text("later\n", encoding="utf-8")
        later = self.commit("later")
        self.assertEqual(check._carried_review_errors(self.history(), ledger, second_key, second,
                                                      {**purported, "at": later}), [])

    def test_a_base_outside_history_carries_nothing(self):
        self.migrate()
        check.MIGRATION_BASE = "f" * 40
        errors, ledger = self.errors()
        self.assertIsNone(ledger)
        self.assertTrue(any("not in git history" in e for e in errors))
        (self.root / check.MIGRATION).unlink()
        errors, ledger = self.errors()
        self.assertIsNone(ledger)
        self.assertTrue(any("not in git history" in e for e in errors))


if __name__ == "__main__":
    unittest.main()
