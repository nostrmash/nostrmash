from contextlib import redirect_stderr
from datetime import datetime, timedelta, timezone
import io
import runpy
from pathlib import Path
import unittest
from unittest.mock import Mock, patch


observer_module = runpy.run_path(str(Path(__file__).with_name("observe-ingest-bootstrap.py")))
usage = observer_module["usage"]


class BootstrapObservationTest(unittest.TestCase):
    def test_failed_check_names_and_terminal_hold_preserve_last_safe_sample(self):
        observe = observer_module["observe"]
        now = datetime.now(timezone.utc)
        plan = dict(starts_at=(now - timedelta(seconds=1)).isoformat(),
                    expires_at=(now + timedelta(seconds=30)).isoformat(), epoch="new",
                    ticket_id="a" * 32, postgres_system_id="1", wal_baseline_bytes=100,
                    max_wal_bytes=1_000, drain_wal_bytes=100)
        checks = dict(prometheus="http://localhost", checks=[
            dict(name=name, max_age_seconds=35) for name in sorted(observer_module["CHECKS"])
        ])
        observer = dict(validate_pressure_checks=Mock(), query_value=Mock(),
                        evaluate=Mock(side_effect=[[], ["cpu", "disk_io"]]))
        publish = Mock()
        samples = Mock(side_effect=[(1, 200, 30, 0, "1"), (4, 275, 40, 8, "1")])
        diagnostic = io.StringIO()
        with patch.dict(observe.__globals__, pg_sample=samples, publish=publish), patch("time.sleep"), redirect_stderr(diagnostic):
            result = observe(plan, "digest", checks, "postgres", Path("observation.json"), 65534, observer)
        self.assertEqual(result, 1)
        live, terminal = [call.args[2] for call in publish.call_args_list]
        self.assertFalse(live["hold"])
        self.assertTrue(terminal["hold"])
        self.assertEqual(terminal["cumulative_wal_bytes"], 175)
        self.assertEqual(terminal["visible_temp_bytes"], 8)
        self.assertEqual(terminal["ticket_sha256"], live["ticket_sha256"])
        self.assertEqual(diagnostic.getvalue(), "Bootstrap resource checks held: cpu, disk_io\n")

    def test_instantaneous_and_total_wal_controls_are_separate(self):
        self.assertFalse(usage((1, 200, 1, 0, "1"), (3, 300, 1, 0, "1"), 100, 201, "1")["hold"])
        self.assertTrue(usage((1, 200, 1, 0, "1"), (3, 300, 1, 0, "1"), 100, 200, "1")["hold"])
        self.assertTrue(usage((1, 100, 1, 0, "1"), (2, 27_000_100, 1, 0, "1"), 100, 100_000_000, "1")["hold"])

    def test_restart_counts_prior_wal_against_the_approved_baseline(self):
        observed = usage((1, 250, 1, 0, "1"), (4, 275, 1, 0, "1"), 100, 150, "1")
        self.assertEqual(observed["cumulative_wal_bytes"], 175)
        self.assertTrue(observed["hold"])

    def test_retained_wal_visible_temp_and_stale_measurements(self):
        self.assertTrue(usage((1, 10, 1, 0, "1"), (2, 20, 8_000_000_000, 0, "1"), 10, 100, "1")["hold"])
        self.assertTrue(usage((1, 10, 1, 0, "1"), (2, 20, 1, 1 << 30, "1"), 10, 100, "1")["hold"])
        with self.assertRaises(ValueError):
            usage((1, 10, 1, 0, "1"), (17, 20, 1, 0, "1"), 10, 100, "1")
        with self.assertRaises(ValueError):
            usage((1, 100, 1, 0, "1"), (2, 90, 1, 0, "1"), 80, 100, "1")
        with self.assertRaises(ValueError):
            usage((1, 100, 1, 0, "1"), (2, 110, 1, 0, "2"), 80, 100, "1")
