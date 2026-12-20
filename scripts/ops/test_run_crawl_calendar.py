import datetime as dt
import hashlib
import json
from pathlib import Path
import runpy
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch


calendar = runpy.run_path(str(Path(__file__).with_name("run-crawl-calendar.py")))
tick = calendar["tick"]
START = dt.datetime(2027, 1, 1, 2, tzinfo=dt.timezone.utc)


class CrawlCalendarTest(unittest.TestCase):
    def setUp(self):
        area = tempfile.TemporaryDirectory()
        self.addCleanup(area.cleanup)
        path = Path(area.name)
        self.args = SimpleNamespace(
            state=path / "state.json", plan=path / "plan.json", runner=path / "runner",
            lease=path / "admission.json", filesystem=path,
        )
        self.args.runner.write_bytes(b"fixture runner")
        self.args.plan.write_text(json.dumps({
            "runner_sha256": hashlib.sha256(b"fixture runner").hexdigest(),
            "slots": [
                {"starts_at": START.isoformat(), "lane": "first_import"},
                {"starts_at": (START + dt.timedelta(days=1)).isoformat(), "lane": "refresh"},
            ],
        }))
        self.pressure = patch.dict(tick.__globals__, {"still_permitting": lambda *_: True})
        self.pressure.start()
        self.addCleanup(self.pressure.stop)

    def receipt(self, request, **fields):
        process = ("a" if request["lane"] == "first_import" else "b") * 32
        return {**request, "process": process, "attempts": 1, "cluster_wal_bytes": 100,
                "custody_bytes": 0, "settled": True, "held": True, "stopped": False, **fields}

    def test_calendar_keeps_budget_and_lane_across_invocations(self):
        calls = []

        def run(_, action, request, timeout):
            saved = json.loads(self.args.state.read_text())["slots"][request["slot"]]
            self.assertEqual(saved, {"status": "running", "reservation": request})
            calls.append((action, request))
            return self.receipt(request)

        with patch.dict(tick.__globals__, {"invoke": run}):
            self.assertEqual(tick(self.args, START), "settled")
            self.assertEqual(tick(self.args, START), "waiting")
            self.assertEqual(tick(self.args, START + dt.timedelta(days=1)), "settled")
            self.assertEqual(tick(self.args, START + dt.timedelta(days=1)), "calendar_complete")
        self.assertEqual([request["attempts"] for _, request in calls], [2, 1])
        self.assertEqual([request["custody_bytes"] for _, request in calls], [0, 33_554_432])

    def test_interruption_never_reissues_and_only_continues_after_exact_reconciliation(self):
        def interrupted(*_):
            raise subprocess.TimeoutExpired("runner", 300)

        with patch.dict(tick.__globals__, {"invoke": interrupted}):
            with self.assertRaises(subprocess.TimeoutExpired):
                tick(self.args, START)

        def recovered(_, action, request, timeout):
            self.assertEqual(action, "reconcile")
            self.assertEqual(timeout, 15)
            return self.receipt(request, stopped=True)

        with patch.dict(tick.__globals__, {"invoke": recovered}):
            self.assertEqual(tick(self.args, START), "interrupted_slot_reconciled")
            self.assertEqual(tick(self.args, START), "waiting")

        def next_grant(_, action, request, _timeout):
            self.assertEqual(action, "run")
            self.assertEqual(request["excluded_processes"], ["a" * 32])
            return self.receipt(request)

        with patch.dict(tick.__globals__, {"invoke": next_grant}):
            self.assertEqual(tick(self.args, START + dt.timedelta(days=1)), "settled")

    def test_pressure_skips_current_slot_without_reauthorization_loop(self):
        with patch.dict(tick.__globals__, {"still_permitting": lambda *_: False}):
            self.assertEqual(tick(self.args, START), "waiting")
        self.assertEqual(json.loads(self.args.state.read_text())["slots"][START.isoformat()],
                         {"status": "skipped"})
        self.assertEqual(tick(self.args, START), "waiting")

    def test_external_runner_receipt_survives_a_calendar_process_restart(self):
        source = b"""#!/usr/bin/env python3
import json
import pathlib
import sys

request = json.load(sys.stdin)
receipt = pathlib.Path(__file__).with_name("dispatch-receipt.json")
if sys.argv[1] == "run":
    result = {"slot": request["slot"], "lane": request["lane"], "process": "c" * 32,
              "settled": True, "held": True, "stopped": True, "attempts": 1,
              "cluster_wal_bytes": 100, "custody_bytes": 0}
    with receipt.open("x") as output:
        json.dump(result, output)
    sys.exit(1)  # Simulate the runner exiting after its durable receipt.
print(receipt.read_text())
"""
        self.args.runner.write_bytes(source)
        self.args.runner.chmod(0o700)
        plan = json.loads(self.args.plan.read_text())
        plan["runner_sha256"] = hashlib.sha256(source).hexdigest()
        self.args.plan.write_text(json.dumps(plan))
        with self.assertRaises(subprocess.CalledProcessError):
            tick(self.args, START)
        restarted = runpy.run_path(str(Path(__file__).with_name("run-crawl-calendar.py")))["tick"]
        self.assertEqual(restarted(self.args, START), "interrupted_slot_reconciled")
        previous = json.loads(self.args.state.read_text())["slots"][START.isoformat()]
        self.assertEqual(previous["receipt"]["process"], "c" * 32)
        self.assertEqual(restarted(self.args, START), "waiting")
