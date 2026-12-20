import json
import tempfile
import unittest
from pathlib import Path
import runpy


HERE = Path(__file__).parent
QUALIFY = runpy.run_path(str(HERE / "qualify-production.py"))
SHA = "a" * 40
OTHER = "b" * 40


def write_fixture(root: Path, **overrides):
    files = {
        "expected_sha": SHA + "\n",
        "readback.json": json.dumps([
            {"role": "api", "source": SHA, "health": "healthy", "runtime": {}},
            {"role": "ingestor", "source": SHA, "health": "healthy", "runtime": {}},
            {"role": "worker", "source": SHA, "health": "healthy", "runtime": {}},
            {"role": "edge", "source": SHA, "health": "healthy", "runtime": {}},
            {"role": "trust_worker", "source": SHA, "health": "healthy", "runtime": {}},
            {"role": "meilisearch", "source": None, "health": "healthy", "runtime": {}},
        ]),
        "health.json": json.dumps({"status": "ok"}),
        "ready.json": json.dumps({"status": "ready"}),
        "storage.json": json.dumps({"level": "normal", "observation": "current"}),
        "workers.json": json.dumps({"progressing": True, "idle": False, "coverage": "complete"}),
        "coverage.json": json.dumps({"monitors": [{"id": "nostrmash-api", "status": "healthy"}]}),
    }
    files.update(overrides)
    for name, value in files.items():
        if value is None:
            continue
        (root / name).write_text(value)


class QualifyProductionTest(unittest.TestCase):
    def test_exact_revision_and_healthy_roles_pass(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root)
            result = QUALIFY["judge"](root)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("ok", result["operational"])

    def test_revision_mismatch_is_correctness_failure(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"readback.json": json.dumps([
                {"role": "api", "source": OTHER, "health": "healthy"},
                {"role": "ingestor", "source": SHA, "health": "healthy"},
                {"role": "worker", "source": SHA, "health": "healthy"},
                {"role": "edge", "source": SHA, "health": "healthy"},
            ])})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("does not match" in item or "do not share" in item for item in result["failures"]))

    def test_storage_pressure_is_operational_warning(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"storage.json": json.dumps({"level": "warn"})})
            result = QUALIFY["judge"](root)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("warning", result["operational"])
            self.assertIn("storage pressure is warn", result["warnings"])

    def test_unavailable_ready_is_not_treated_as_healthy(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"ready.json": None})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertIn("ready.json", result["unavailable"])

    def test_independent_monitor_failure_is_not_a_rollback(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"coverage.json": json.dumps({
                "monitors": [{"id": "upstream-relay", "status": "down", "failure_kind": "operational"}]
            })})
            result = QUALIFY["judge"](root)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("warning", result["operational"])
            self.assertTrue(any("not a rollback" in item for item in result["warnings"]))

    def test_secret_values_are_not_required_or_emitted(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root)
            result = QUALIFY["judge"](root)
            dumped = json.dumps(result)
            self.assertNotIn("DATABASE_URL", dumped)
            self.assertNotIn("ALERTMANAGER", dumped)


if __name__ == "__main__":
    unittest.main()
