import argparse
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "expiry_plan", Path(__file__).with_name("plan-kind1-expiry.py")
)
expiry_plan = importlib.util.module_from_spec(spec)
spec.loader.exec_module(expiry_plan)


class ExpiryPlannerTest(unittest.TestCase):
    def setUp(self):
        private = tempfile.TemporaryDirectory()
        self.addCleanup(private.cleanup)
        directory = Path(private.name)
        self.args = argparse.Namespace(
            audit=directory / "lifecycle-audit",
            output=directory / "pending.json",
            lease=directory / "pressure",
            filesystem=directory,
            reserve=100_000_000_000,
            recovery_bytes=64_000_000,
            max_payload_bytes=262144,
            generation=1,
            digest="a" * 64,
            after_first_seen=None,
            after_id=None,
            as_of="2027-03-16T09:30:00+00:00",
            prospective=False,
            skip_empty=False,
        )
        self.page = {
            "generation": 1,
            "digest": self.args.digest,
            "cutoff": "2026-12-16T09:30:00Z",
            "scanned": 0,
            "payload_sha256_by_id": {},
            "payload_bytes": 0,
            "page_full": False,
        }

    @staticmethod
    def result(page):
        return subprocess.CompletedProcess([], 0, stdout=json.dumps(page).encode())

    @patch.object(expiry_plan, "check_resources", return_value=200_000_000_000)
    @patch.object(expiry_plan.subprocess, "run")
    def test_prospective_emits_only_partial_counts(self, run, _):
        self.args.prospective = True
        run.return_value = self.result({
            "policy_digest": self.args.digest,
            "pages": [{"generation": 1, "coverage": "partial", "old_both_clocks": 0}],
        })
        with patch("builtins.print") as output:
            expiry_plan.plan(self.args)
        self.assertNotIn("-active-custody", run.call_args.args[0])
        self.assertIn('"coverage": "partial"', output.call_args.args[0])
        self.assertFalse(self.args.output.exists())

    @patch.object(expiry_plan, "check_resources", return_value=200_000_000_000)
    @patch.object(expiry_plan.subprocess, "run")
    def test_exhausted_empty_page_leaves_no_pending_file(self, run, _):
        self.args.skip_empty = True
        run.return_value = self.result(self.page)
        with patch("builtins.print"):
            expiry_plan.plan(self.args)
        self.assertIn("-active-custody", run.call_args.args[0])
        self.assertFalse(self.args.output.exists())

    @patch.object(expiry_plan, "check_resources", return_value=200_000_000_000)
    @patch.object(expiry_plan.subprocess, "run")
    def test_protected_full_page_preserves_the_review_cursor(self, run, _):
        self.args.skip_empty = True
        self.args.after_first_seen = "2026-12-16T09:21:56.871979Z"
        self.args.after_id = "b" * 64
        page = {**self.page, "page_full": True, "scanned": 128,
                "next": {"FirstSeenAt": "2026-12-16T09:22:05.000001Z", "ID": "c" * 64}}
        run.return_value = self.result(page)
        with patch("builtins.print"):
            expiry_plan.plan(self.args)
        self.assertIn(self.args.as_of, run.call_args.args[0])
        self.assertEqual(json.loads(self.args.output.read_text()), page)

    @patch.object(expiry_plan, "check_resources")
    @patch.object(expiry_plan.subprocess, "run")
    def test_unavailable_custody_and_post_query_pressure_leave_no_pending_file(self, run, resources):
        resources.return_value = 200_000_000_000
        run.side_effect = subprocess.CalledProcessError(1, ["audit"])
        with self.assertRaises(subprocess.CalledProcessError):
            expiry_plan.plan(self.args)
        self.assertFalse(self.args.output.exists())
        run.side_effect = None
        run.return_value = self.result(self.page)
        resources.side_effect = [200_000_000_000, ValueError("pressure blocked")]
        with self.assertRaises(ValueError):
            expiry_plan.plan(self.args)
        self.assertFalse(self.args.output.exists())
