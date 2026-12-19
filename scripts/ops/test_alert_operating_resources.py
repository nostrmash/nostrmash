from datetime import datetime, timedelta, timezone
from pathlib import Path
import runpy
import unittest


alert_reasons = runpy.run_path(str(Path(__file__).with_name("alert-operating-resources.py")))["alert_reasons"]


class OperatingAlertTest(unittest.TestCase):
    def test_only_latest_operating_status_contributes_capacity_alerts(self):
        now = datetime.now(timezone.utc)
        lease = {"observed_at": now.isoformat(), "allow": False}
        transition = {"warnings": ["transition-durable"], "holds": ["family-graph_edges"]}
        pressure = {"policy": "operating-v1", "warnings": ["durable-capacity", "profiles"],
                    "holds": ["queue-author-analytics-depth", "physical-reserve"]}
        recovered = dict(pressure, warnings=[], holds=[])
        self.assertEqual(alert_reasons([transition, pressure], lease, now),
                         ["durable-capacity", "physical-reserve"])
        self.assertEqual(alert_reasons([transition, pressure, recovered], lease, now), [])

    def test_missing_stale_and_future_lease_trigger_monitoring(self):
        now = datetime.now(timezone.utc)
        self.assertEqual(alert_reasons([], {}, now), ["missing-admission-lease"])
        for seconds in (-15, 5):
            with self.subTest(seconds=seconds):
                lease = {"observed_at": (now + timedelta(seconds=seconds)).isoformat(), "allow": True}
                self.assertEqual(alert_reasons([], lease, now), ["stale-admission-lease"])


if __name__ == "__main__":
    unittest.main()
