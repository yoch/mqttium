#!/usr/bin/env python3
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests/system"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from count_not_exercised import collect  # noqa: E402
from tcp_probe import not_exercised  # noqa: E402


class NotExercisedTests(unittest.TestCase):
    def test_record_names_decision_limits_and_is_not_verified(self):
        record = not_exercised("F-capacity", "references", 128, 65536, "0051")
        self.assertEqual(record["status"], "NOT_EXERCISED")
        self.assertFalse(record["verified"])
        self.assertEqual(record["not_exercised"],
                         "quota changed by decision 0051 (references 128 \u2192 65536)")

    def test_nested_records_in_every_receipt_are_counted(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "a").mkdir()
            (root / "b" / "c").mkdir(parents=True)
            (root / "a" / "receipt.json").write_text(json.dumps(
                {"status": "NOT_EXERCISED", "cases": [{"status": "PASS"},
                 not_exercised("C", "sessions", 128, 4096, "0051")]}))
            (root / "b" / "c" / "receipt.json").write_text(json.dumps(
                {"cases": [{"criterion": "takeover", "status": "PASS",
                            "full": not_exercised("full", "sessions", 128, 4096, "0051")}]}))
            (root / "b" / "c" / "full").mkdir()
            (root / "b" / "c" / "full" / "result.json").write_text(json.dumps(
                not_exercised("full", "sessions", 128, 4096, "0051")))
            (root / "d").mkdir()
            (root / "d" / "result.json").write_text(json.dumps(
                {"cases": [not_exercised("pressure", "max_targets", 16, 1024, "0051")]}))
            (root / "index.json").write_text(json.dumps(
                {"copy": not_exercised("C", "sessions", 128, 4096, "0051")}))
            found = collect(root)
        self.assertEqual([(row["receipt"], row["criterion"]) for row in found],
                         [("a/receipt.json", "C"), ("b/c/receipt.json", "full"),
                          ("d/result.json", "pressure")])


if __name__ == "__main__":
    unittest.main()
