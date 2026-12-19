import datetime
import io
import json
import runpy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

observer = runpy.run_path(Path(__file__).with_name("crawl-pilot-observer.py"))
check = {
    "name": "disk",
    "query": "disk",
    "age_query": "disk_age",
    "min": 100,
    "max_age_seconds": 30,
}


class PilotObserverTest(unittest.TestCase):
    def test_exact_floors_and_staleness(self):
        evaluate = observer["evaluate"]
        self.assertEqual(evaluate([check], {"disk": 100, "disk_age": 30}.__getitem__), [])
        for samples in ({"disk": 99, "disk_age": 1}, {"disk": 120, "disk_age": 31},
                        {"disk": 120}, {"disk": 120, "disk_age": float("nan")}):
            self.assertEqual(evaluate([check], samples.__getitem__), ["disk"])

    def test_prometheus_payload_must_have_one_finite_sample(self):
        def payload(rows):
            return json.dumps({
                "status": "success",
                "data": {"resultType": "vector", "result": [{"value": [20, row]} for row in rows]},
            }).encode()
        with patch("urllib.request.urlopen", return_value=io.BytesIO(payload(["42"]))):
            self.assertEqual(observer["query_value"]("http://prometheus.local", "trusted"), 42)
        for rows in ([], ["42", "43"], ["NaN"], ["+Inf"]):
            with patch("urllib.request.urlopen", return_value=io.BytesIO(payload(rows))):
                with self.assertRaises(ValueError):
                    observer["query_value"]("http://prometheus.local", "trusted")

    def test_publish_is_process_bound_and_reflects_hard_pressure(self):
        now = datetime.datetime.now(datetime.timezone.utc)
        data = {
            "mode": "first_import_v2",
            "author": "ab" * 32,
            "lease": {"process": "example"},
            "relays": ["wss://approved.example"],
            "max_requests_per_relay": 1,
            "max_wal_bytes_per_attempt": 1024,
        }
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "permit"
            observer["publish"](output, data, now, True)
            self.assertTrue(json.loads(output.read_text())["pressure"]["safe"])
            observer["publish"](output, data, now, False)
            result = json.loads(output.read_text())
            self.assertFalse(result["pressure"]["safe"])
            self.assertEqual(result["pressure"]["healthy_until"], now.isoformat())
            self.assertEqual(result["lease"]["process"], "example")
            self.assertEqual(result["max_requests_per_relay"], 1)
            self.assertEqual(result["relays"], data["relays"])
            self.assertEqual(result["mode"], "first_import_v2")
            self.assertEqual(result["author"], "ab" * 32)
            self.assertEqual(result["max_wal_bytes_per_attempt"], 1024)
            self.assertEqual(list(Path(directory).iterdir()), [output])

    def test_operator_configuration_requires_the_exact_permit_shape(self):
        now = datetime.datetime.now(datetime.timezone.utc)
        valid = {
            "mode": "first_import_v2",
            "author": "ab" * 32,
            "prometheus": "https://prometheus.example",
            "checks": [check],
            "max_requests_per_relay": 1,
            "max_wal_bytes_per_attempt": 1024,
            "relays": ["wss://approved.example"],
            "lease": {
                "process": "test",
                "expires_at": (now + datetime.timedelta(minutes=5)).isoformat(),
                "maximum": {
                    "authors": 1, "requests": 1, "bytes": 3211264, "edges": 64, "first_import_attempts": 1, "wal_bytes": 1024,
                },
            },
        }
        with tempfile.TemporaryDirectory() as directory:
            configuration = Path(directory) / "config.json"
            configuration.write_text(json.dumps(valid))
            loaded, _ = observer["load_configuration"](configuration)
            self.assertEqual(loaded, valid)
            invalid = (
                ("mode", "full_refresh"),
                ("author", ""),
                ("author", "AB" * 32),
                ("max_requests_per_relay", 2),
                ("max_wal_bytes_per_attempt", 1025),
                ("relays", []),
                ("relays", ["wss://later.example", "wss://earlier.example"]),
                ("relays", ["wss://user:password@relay.example"]),
            )
            for field, value in invalid:
                configuration.write_text(json.dumps({**valid, field: value}))
                with self.assertRaises(ValueError):
                    observer["load_configuration"](configuration)

    def test_host_pressure_stops_on_staleness_disk_and_wal(self):
        check_pressure = observer["host_failures"]
        limits = {
            "min_free_bytes": 1000, "max_retained_wal_bytes": 500,
            "max_generated_wal_bytes_per_second": 80,
        }
        previous = (100, 1200, 1000, 400)
        for current, expected in (
            ((102, 1100, 1150, 500), []),
            ((102, 999, 1100, 400), ["available_disk"]),
            ((102, 1100, 1100, 501), ["retained_wal"]),
            ((102, 1100, 1161, 500), ["generated_wal"]),
            ((102, 1100, 999, 500), ["host_wal_freshness"]),
            ((107, 1100, 1101, 500), ["host_wal_freshness"]),
        ):
            self.assertEqual(check_pressure(previous, current, limits), expected)

    def test_recoverable_wal_pause_requires_thirty_consecutive_seconds_below_hysteresis(self):
        state = observer["recoverable_wal_state"]
        limits = {"max_generated_wal_bytes_per_second": 80}
        previous = (100, 1200, 1000, 400)
        current = (102, 1200, 1161, 400)
        paused, quiet = state(previous, current, limits, ["generated_wal"], False, None)
        self.assertEqual((paused, quiet), (True, None))
        for n in range(1, 15):
            previous, current = current, (102 + n * 2, 1200, current[2] + 120, 400)
            paused, quiet = state(previous, current, limits, [], paused, quiet)
            self.assertEqual((paused, quiet), (True, 102))
        previous, current = current, (132, 1200, current[2] + 121, 400)
        self.assertEqual(state(previous, current, limits, [], paused, quiet), (True, None))
        quiet = None
        for n in range(1, 16):
            previous, current = current, (132 + n * 2, 1200, current[2] + 120, 400)
            paused, quiet = state(previous, current, limits, [], paused, quiet)
        self.assertEqual((paused, quiet), (False, None))

    def test_one_shot_revokes_without_renewal_on_lost_host_telemetry(self):
        import argparse

        now = datetime.datetime.now(datetime.timezone.utc)
        data = {
            "mode": "first_import_v2", "author": "ab" * 32,
            "prometheus": "https://prometheus.example", "checks": [check],
            "lease": {"process": "test"}, "relays": ["wss://approved.example"],
            "max_requests_per_relay": 1, "max_wal_bytes_per_attempt": 1024,
            "local_limits": {
                "min_free_bytes": 1000, "max_retained_wal_bytes": 500,
                "max_generated_wal_bytes_per_second": 80,
            },
        }
        args = argparse.Namespace(local_guard=("fixture-db", "/"), output=None, reader_gid=None)
        samples = [(100, 1200, 1000, 400), (102, 1100, 1150, 500), OSError("no sample")]
        scope = observer["guarded_once"].__globals__
        with patch.dict(scope), patch("time.sleep"):
            scope["evaluate"] = lambda *_: []
            scope["read_host_pressure"] = lambda *_: next_sample()
            pressure = []
            scope["publish"] = lambda _, __, ___, safe, ____: pressure.append(safe)

            def next_sample():
                sample = samples.pop(0)
                if isinstance(sample, Exception):
                    raise sample
                return sample

            self.assertEqual(observer["guarded_once"](args, data, now + datetime.timedelta(seconds=30)), 1)
            self.assertEqual(pressure, [True, False])

    def test_scoped_refresh_carries_both_wal_reservations_and_exact_identities(self):
        now = datetime.datetime.now(datetime.timezone.utc)
        valid = {
            "mode": "bounded_refresh_v1", "author": "ab" * 32,
            "candidate_event_id": "bc" * 32, "predecessor_event_id": "cd" * 32,
            "prometheus": "https://prometheus.example", "checks": [check],
            "max_requests_per_relay": 1, "max_wal_bytes_per_attempt": 1024,
            "retirement_wal_bytes": 2048, "relays": ["wss://approved.example"],
            "lease": {
                "process": "test", "expires_at": (now + datetime.timedelta(minutes=1)).isoformat(),
                "maximum": {
                    "authors": 1, "requests": 1, "bytes": 3211264, "edges": 64,
                    "first_import_attempts": 1, "wal_bytes": 3072,
                },
            },
        }
        with tempfile.TemporaryDirectory() as directory:
            configuration = Path(directory) / "config.json"
            output = Path(directory) / "permit"
            configuration.write_text(json.dumps(valid))
            loaded, _ = observer["load_configuration"](configuration)
            observer["publish"](output, loaded, now, True)
            state = json.loads(output.read_text())
            for key in ("candidate_event_id", "predecessor_event_id", "retirement_wal_bytes"):
                self.assertEqual(state[key], valid[key])
            for key, value in (("candidate_event_id", "cd" * 32),
                               ("retirement_wal_bytes", 0), ("retirement_wal_bytes", 3000),
                               ("mode", "first_import_v2")):
                configuration.write_text(json.dumps({**valid, key: value}))
                with self.assertRaises(ValueError):
                    observer["load_configuration"](configuration)

    def test_retirement_observer_emits_one_expiring_operator_permit(self):
        now = datetime.datetime.now(datetime.timezone.utc)
        valid = {
            "mode": "scoped_retirement_v1", "event_id": "bc" * 32,
            "prometheus": "https://prometheus.example", "checks": [check],
            "valid_until": (now + datetime.timedelta(seconds=15)).isoformat(),
            "max_wal_bytes": 2048,
            "expected_spent_at": (now - datetime.timedelta(minutes=1)).isoformat(),
            "trim_oversized": True,
        }
        with tempfile.TemporaryDirectory() as directory:
            configuration = Path(directory) / "config.json"
            output = Path(directory) / "permit"
            configuration.write_text(json.dumps(valid))
            loaded, expires = observer["load_configuration"](configuration)
            observer["publish"](output, loaded, expires, True)
            state = json.loads(output.read_text())
            self.assertTrue(state["pressure_safe"])
            self.assertEqual(state["pressure_healthy_until"], expires.isoformat())
            for key in ("event_id", "valid_until", "max_wal_bytes", "expected_spent_at", "trim_oversized"):
                self.assertEqual(state[key], valid[key])
            for field, value in (("expected_spent_at", None), ("event_id", ""),
                                 ("max_wal_bytes", 0), ("valid_until", now.isoformat())):
                configuration.write_text(json.dumps({**valid, field: value}))
                with self.assertRaises(ValueError):
                    observer["load_configuration"](configuration)
