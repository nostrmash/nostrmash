import datetime
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest


script = Path(__file__).with_name("export-meili-protected-task-evidence.py")
spec = importlib.util.spec_from_file_location("evidence", script)
evidence = importlib.util.module_from_spec(spec)
spec.loader.exec_module(evidence)


class TaskEvidenceTest(unittest.TestCase):
    def fixture(self):
        def get(endpoint, query=None):
            if endpoint == "/version":
                return {"pkgVersion": "1.56.0"}
            if not query.get("types") and not query.get("statuses"):
                return {"total": 900, "results": [{"uid": 899}]}
            if query.get("types") == "settingsUpdate":
                return {"total": 4, "results": [{"uid": 7}]}
            failed = {"uid": 10, "status": "failed", "type": "indexCreation",
                      "error": {"code": "index_already_exists", "message": "secret from engine"}}
            snapshot = {"uid": 9, "status": "succeeded", "type": "snapshotCreation",
                        "details": {"path": "private path"}}
            if query.get("statuses"):
                return {"total": 1, "results": [failed]}
            if query.get("from"):
                return {"total": 2, "results": [snapshot]}
            return {"total": 2, "results": [failed], "next": 9}
        return get

    def test_exact_redacted_capture_and_immutable_output(self):
        report = evidence.capture(self.fixture(), datetime.datetime.now(datetime.timezone.utc))
        self.assertEqual(report["high_uid"], 899)
        self.assertEqual(report["successful_settings_count"], 4)
        self.assertEqual([task["uid"] for task in report["protected"]], [9, 10])
        self.assertEqual(report["protected"][1]["error_code"], "index_already_exists")
        payload = json.dumps(report).encode()
        self.assertNotIn(b"secret", payload)
        self.assertNotIn(b"private path", payload)
        with tempfile.TemporaryDirectory() as work:
            output = Path(work) / "report.json"
            evidence.publish(output, payload)
            self.assertEqual(output.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(FileExistsError):
                evidence.publish(output, b"overwrite")
            self.assertEqual(output.read_bytes(), payload)

    def test_capture_rejects_high_water_change(self):
        original = self.fixture()
        reads = 0

        def get(endpoint, query=None):
            nonlocal reads
            result = original(endpoint, query)
            if query and not query.get("types") and not query.get("statuses"):
                reads += 1
                result["total"] += reads
            return result

        with self.assertRaisesRegex(RuntimeError, "queue changed"):
            evidence.capture(get, datetime.datetime.now(datetime.timezone.utc))

    def test_capture_rejects_external_plaintext(self):
        with self.assertRaisesRegex(ValueError, "HTTPS"):
            evidence.request_api("http://example.test", "synthetic")


    def test_native_cleanup_includes_failed_and_canceled_receipts(self):
        report = {"total_tasks": 999_995, "high_uid": 999_999, "protected": [
            {"uid": 8, "status": "failed"}, {"uid": 99_999, "status": "canceled"},
            {"uid": 100_003, "status": "succeeded"}, {"uid": 100_007, "status": "succeeded"},
            {"uid": 10, "status": "enqueued"},
        ]}

        def get(endpoint, query=None):
            self.assertEqual("/tasks", endpoint)
            if query.get("statuses") == "enqueued,processing":
                return {"total": 2}
            return {"total": 999_995, "results": [{"uid": 999_999}]}

        result = evidence.cleanup_exposure(get, report)
        self.assertEqual(5, result["tasks_to_cleanup_threshold"])
        self.assertEqual(2, result["protected_finished_candidates_lower"])
        self.assertEqual(3, result["protected_finished_candidates_upper"])
        report["high_uid"] = 1_000_000
        with self.assertRaisesRegex(RuntimeError, "stock changed"):
            evidence.cleanup_exposure(get, report)
