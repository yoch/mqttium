"""Packaging keeps Cargo progress separate from machine-readable metadata."""
import json
import tarfile
import tempfile
from pathlib import Path
import subprocess
import sys
import unittest
import platform
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
from build_preview import command
import build_preview
import check_preview


class PreviewCommandTests(unittest.TestCase):
    def test_execution_identity_is_distinct_from_build_identity(self):
        build={"platform":"different-build-host","machine":"different-build-machine"}
        with patch.object(platform,"platform",return_value="actual-execution-host"), patch.object(platform,"machine",return_value="actual-execution-machine"):
            observed=check_preview.platforms(build)
        self.assertEqual(observed["build_platform"],"different-build-host")
        self.assertEqual(observed["execution_platform"],"actual-execution-host","build_host_misreported_as_execution_host")
        self.assertEqual(observed["execution_machine"],"actual-execution-machine")

    def test_normal_package_contains_will_demo_and_explicit_profile(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary)/"repo"/"mqttiumd"
            (root/"preview").mkdir(parents=True)
            for name in ("README.md", "start.sh", "demo.sh", "expiry-demo.sh", "will-demo.sh",
                         "SECURE.md", "start-tls.sh", "secure-demo.sh", "demo-pki.py", "identities.example.json",
                         "POLICY.md", "policy-demo.py", "identities.next.example.json", "retained-will-demo.py", "PILOT.md", "FORWARD.md", "SPLIT.md", "SITE.md"):
                (root/"preview"/name).write_text("fixture "+name)
            (root/"docs/pilot").mkdir(parents=True)
            (root/"docs/pilot/decision.md").write_text("identified qualification fixture\n")
            (root/"preview/pilot").mkdir()
            (root/"preview/pilot/load.py").write_text("# normal pilot fixture\n")
            (root/"preview/pilot/forward_client.py").write_text("# store-and-forward fixture\n")
            (root/"tools").mkdir()
            (root/"tools/run_prepilot_reception.sh").write_text("#!/bin/sh\nexit 0\n")
            (root/"tools/run_forward_reception.sh").write_text("#!/bin/sh\nexit 0\n")
            (root/"tools/run_split_reception.sh").write_text("#!/bin/sh\nexit 0\n")
            (root/"tools/run_site_reception.sh").write_text("#!/bin/sh\nexit 0\n")
            (root/"preview/pilot/operate.py").write_text("# packaged site supervisor\n")
            (root/"tests/system").mkdir(parents=True)
            (root/"tests/system/policy_transition_reception.py").write_text("from normal_helper import recovery\n")
            (root/"tests/system/normal_helper.py").write_text("recovery = True\n")
            (root/"contracts/v1").mkdir(parents=True)
            (root/"contracts/v1/product-profile.json").write_text('{"receipt_slots":8192}\n')
            (root/"contracts/schema/v1").mkdir(parents=True)
            (root/"contracts/schema/v1/product-event.schema.json").write_text('{"$defs":{}}\n')
            for name in ("LICENSE","NOTICE"):
                (root.parent/name).write_text("license fixture")
            product=root/"crates"/"mqttiumd"
            product.mkdir(parents=True)
            (product/"Cargo.toml").write_text("fixture")
            target=Path(temporary)/"target"
            (target/"release").mkdir(parents=True)
            (target/"release"/"mqttiumd").write_bytes(b"identified-normal-fixture")
            def describe(*args,cwd=None):
                if args[:2]==("cargo","tree"):
                    return "mqttiumd v0.0.0 features=\n"
                if args[:2]==("cargo","metadata"):
                    return json.dumps({"packages":[{"id":"product","name":"mqttiumd","version":"0.0.0","license":"Apache-2.0","manifest_path":str(product/"Cargo.toml")}],"resolve":{"nodes":[{"id":"product","deps":[]}]}})
                if args[0]=="ldd":
                    return "compatible-test-runtime\n"
                if args[0]=="rustc":
                    return "identified-test-compiler\n"
                self.fail(f"unexpected build command {args!r}")
            with patch.object(build_preview,"command",side_effect=describe),patch.object(build_preview.subprocess,"run"):
                archive=build_preview.build_pinned(Path(temporary)/"out",target,root,"a"*40)
            with tarfile.open(archive) as packed:
                names=packed.getnames()
                self.assertTrue(any(name.endswith("/will-demo.sh") for name in names),"packaged_will_demo_missing")
                for name in ("SECURE.md", "start-tls.sh", "secure-demo.sh", "demo-pki.py", "identities.example.json",
                             "POLICY.md", "policy-demo.py", "identities.next.example.json", "retained-will-demo.py"):
                    self.assertTrue(any(member.endswith("/" + name) for member in names), name)
                for name in ("PILOT.md", "run-qualification.sh", "pilot/load.py", "FORWARD.md",
                             "run-forward-reception.sh", "pilot/forward_client.py", "SPLIT.md", "run-split-reception.sh", "SITE.md", "run-site-reception.sh", "pilot/operate.py",
                             "tests/system/policy_transition_reception.py", "tests/system/normal_helper.py",
                             "preview/demo-pki.py", "preview/policy-demo.py", "qualification/decision.md",
                             "contracts/v1/product-profile.json",
                             "contracts/schema/v1/product-event.schema.json"):
                    self.assertTrue(any(member.endswith("/"+name) for member in names),
                                    "packaged_pilot_dependency_missing: "+name)
                info=next(item for item in packed.getmembers() if item.name.endswith("/BUILD.json"))
                build=json.load(packed.extractfile(info))
            self.assertEqual(build["sqlite_schema"],14,"will_schema_not_named")
            self.assertEqual(build["listener_profiles"]["loopback_cleartext"], {"sqlite_schema": 14, "tls": False})
            self.assertEqual(build["listener_profiles"]["private_mtls"], {
                "sqlite_schema": 15, "tls_version": "TLS1.3", "client_certificate": "required",
                "tls_resumption": False, "early_data": False,
            })
            self.assertEqual(build["will_profile"],{"qos":1,"retain":True,"delay_interval":0,"message_expiry":False,"intent_slots":1024})
            self.assertEqual(build["features"],[])
            self.assertFalse(build["instrumented"])
            self.assertEqual(build["offline_policy"], {
                "plan_format": "mqttiumd.policy-plan.v1", "sqlite_schema": 15,
                "scope": "monotone", "tool": "mqttiumd policy",
            })

    def test_dependency_download_progress_cannot_prefix_metadata_json(self):
        output = command(sys.executable, "-c",
            "import sys; print('Downloading dependency',file=sys.stderr); print('{\"packages\":[]}')")
        self.assertEqual(json.loads(output), {"packages": []}, "cargo_progress_polluted_metadata")

    def test_failure_keeps_its_diagnostic_separate(self):
        with self.assertRaises(subprocess.CalledProcessError) as caught:
            command(sys.executable, "-c", "import sys; print('fetch refused',file=sys.stderr); sys.exit(7)")
        self.assertEqual(caught.exception.returncode, 7)
        self.assertIn("fetch refused", caught.exception.stderr or "", "packaging_failure_cause_lost")


class PreviewStartBannerTests(unittest.TestCase):
    def test_banner_prints_the_quotas_the_broker_announces(self):
        # A stand-in broker announces distinctive quotas; the banner must print
        # exactly those, and none of a copy kept in the script.
        ready = {"address": "127.0.0.1:41883", "max_sessions": 4111, "max_connections": 17,
                 "max_subscriptions": 16411, "max_targets": 1031, "receipt_slots": 65541,
                 "max_payload_bytes": 1048579, "retained_topics": 4099}
        will = {"max_will_intents": 1027, "will": True}
        stored = {"stored_bytes": "268435459", "retained_bytes": "134217729", "will_bytes": "33554437"}
        with tempfile.TemporaryDirectory() as temporary:
            package = Path(temporary) / "package"
            package.mkdir()
            start = package / "start.sh"
            start.write_bytes((Path(__file__).resolve().parents[2] / "preview" / "start.sh").read_bytes())
            start.chmod(0o755)
            lines = [json.dumps({"details": details, "format": "mqttiumd.product-event", "kind": kind,
                                 "schema_version": 1}, separators=(",", ":"), sort_keys=True)
                     for kind, details in (("stored_messages_limit", stored), ("will_capabilities", will),
                                           ("ready", ready))]
            broker = package / "mqttiumd"
            broker.write_text("#!/bin/sh\nwhile [ $# -gt 0 ]; do [ \"$1\" = --events ] && events=$2; shift; done\n"
                              + "".join(f"printf '%s\\n' '{line}' >> \"$events\"\n" for line in lines)
                              + "sleep 2\n")
            broker.chmod(0o755)
            result = subprocess.run([str(start), str(Path(temporary) / "data")], cwd=package,
                                    capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        printed = result.stdout.splitlines()
        self.assertIn("ready address=127.0.0.1:41883", printed)
        self.assertIn("quotas announced by the broker: sessions=4111 connections=17 subscriptions=16411 "
                      "destinations/publication=1031 receipts=65541 payload_bytes=1048579 "
                      "retained_topics=4099 will_intents=1027 stored_bytes=268435459 "
                      "retained_bytes=134217729 will_bytes=33554437", printed, "banner_quotas_not_announced")
        self.assertNotIn("sessions=128", result.stdout, "banner_quotas_stale_copy")


if __name__ == "__main__":
    unittest.main()
