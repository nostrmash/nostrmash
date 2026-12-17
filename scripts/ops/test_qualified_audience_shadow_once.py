import importlib.util
import subprocess
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


path = Path(__file__).with_name("qualified-audience-shadow-once.py")
spec = importlib.util.spec_from_file_location("shadow_once", path)
shadow_once = importlib.util.module_from_spec(spec)
spec.loader.exec_module(shadow_once)


class QualificationShadowSupervisorTest(unittest.TestCase):
    def config(self):
        return {
            "prometheus": "http://localhost:9090",
            "checks": [
                {"name": name, "max_age_seconds": 90}
                for name in sorted(shadow_once.REQUIRED_PRESSURE_CHECKS)
            ],
            "local_limits": {
                "min_free_bytes": 100_000_000_000,
                "max_retained_wal_bytes": 10,
                "max_generated_wal_bytes_per_second": 10,
                "max_generated_wal_bytes": 20,
            },
        }

    def test_missing_mandatory_control_refuses_to_launch(self):
        observer = Mock()
        config = self.config()
        config["checks"] = config["checks"][1:]
        with patch.object(shadow_once.subprocess, "Popen") as start:
            with self.assertRaisesRegex(ValueError, "missing mandatory controls"):
                shadow_once.run_shadow(observer, config, "postgres", "/", ["worker"])
        start.assert_not_called()
        observer.read_host_pressure.assert_not_called()

    def test_missing_pressure_stops_before_starting(self):
        observer = Mock()
        observer.read_host_pressure.side_effect = [(1, 120_000_000_000, 10, 5), (2, 120_000_000_000, 10, 5)]
        observer.evaluate.return_value = ["fresh"]
        observer.host_failures.return_value = []
        with patch.object(shadow_once.subprocess, "Popen") as start:
            with self.assertRaisesRegex(ValueError, "fresh"):
                shadow_once.run_shadow(observer, self.config(), "postgres", "/", ["worker"])
        start.assert_not_called()

    def test_total_generated_wal_stops_without_another_heartbeat(self):
        observer = Mock()
        observer.read_host_pressure.side_effect = [
            (1, 120_000_000_000, 10, 5),
            (2, 120_000_000_000, 16, 5),
            (3, 120_000_000_000, 31, 5),
        ]
        observer.evaluate.return_value = []
        observer.host_failures.return_value = []
        child = Mock()
        child.poll.return_value = None
        child.wait.side_effect = [subprocess.TimeoutExpired("worker", 2), 1]
        with patch.object(shadow_once.subprocess, "Popen", return_value=child) as start:
            with self.assertRaisesRegex(ValueError, "total_generated_wal"):
                shadow_once.run_shadow(observer, self.config(), "postgres", "/", ["worker"])
        start.assert_called_once()
        child.stdin.write.assert_called_once()
        child.stdin.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
