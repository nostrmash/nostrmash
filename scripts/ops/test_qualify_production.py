import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
import runpy


HERE = Path(__file__).parent
QUALIFY = runpy.run_path(str(HERE / "qualify-production.py"))
SHA = "a" * 40
OTHER = "b" * 40
NOW = datetime(2026, 12, 20, 20, 0, tzinfo=timezone.utc)


def stamp(delta: timedelta = timedelta()) -> str:
    return (NOW + delta).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def role(name, source=SHA, health="healthy", count=1):
    row = {"role": name, "source": source, "health": health, "runtime": {}}
    if count is not None:
        row["container_count"] = count
    return row


def write_fixture(root: Path, **overrides):
    files = {
        "now": stamp() + "\n",
        "expected_sha": SHA + "\n",
        "readback.json": json.dumps([
            role("api"),
            role("ingestor"),
            role("worker"),
            role("edge"),
            role("trust_worker"),
            role("meilisearch", source=None),
        ]),
        "health.json": json.dumps({"status": "ok", "observed_at": stamp()}),
        "ready.json": json.dumps({"status": "ready", "observed_at": stamp()}),
        "storage.json": json.dumps({"level": "normal", "observation": "current", "observed_at": stamp()}),
        "workers.json": json.dumps({
            "progressing": True,
            "idle": False,
            "coverage": "complete",
            "observed_at": stamp(),
        }),
        "coverage.json": json.dumps({
            "observed_at": stamp(),
            "monitors": [{"id": "nostrmash-api", "status": "healthy"}],
        }),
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
                role("api", source=OTHER),
                role("ingestor"),
                role("worker"),
                role("edge"),
            ])})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("does not match" in item or "do not share" in item for item in result["failures"]))

    def test_storage_pressure_is_operational_warning(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"storage.json": json.dumps({
                "level": "warn",
                "observation": "current",
                "observed_at": stamp(),
            })})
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
                "observed_at": stamp(),
                "monitors": [{"id": "upstream-relay", "status": "down", "failure_kind": "operational"}],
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

    def test_reproduced_false_pass_is_rejected(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(
                root,
                **{
                    "expected_sha": "\n",
                    "readback.json": json.dumps([
                        role("api", count=None),
                        role("ingestor", count=None),
                        role("worker", count=None),
                        role("edge", count=None),
                        role("trust_worker", count=None),
                        role("meilisearch", source=None, count=None),
                    ]),
                    "health.json": json.dumps({"status": "ok", "observed_at": "2020-01-01T00:00:00Z"}),
                    "ready.json": json.dumps({"status": "ready", "observed_at": "2020-01-01T00:00:00Z"}),
                    "storage.json": "{}",
                    "workers.json": "{}",
                    "coverage.json": "{}",
                },
            )
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertNotEqual("ok", result["operational"])
            self.assertTrue(any("empty" in item for item in result["failures"]))

    def test_empty_expected_sha_fails(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"expected_sha": "\n"})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("empty" in item for item in result["failures"]))

    def test_duplicate_role_observations_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"readback.json": json.dumps([
                role("api"),
                role("api"),
                role("ingestor"),
                role("worker"),
                role("edge"),
            ])})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("duplicated" in item for item in result["failures"]))

    def test_missing_container_counts_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"readback.json": json.dumps([
                role("api", count=None),
                role("ingestor", count=None),
                role("worker", count=None),
                role("edge", count=None),
            ])})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("container count is missing" in item for item in result["failures"]))

    def test_stale_health_and_readiness_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            stale = stamp(timedelta(hours=-2))
            write_fixture(root, **{
                "health.json": json.dumps({"status": "ok", "observed_at": stale}),
                "ready.json": json.dumps({"status": "ready", "observed_at": stale}),
            })
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("stale" in item for item in result["failures"]))

    def test_empty_and_malformed_operational_evidence_stay_unavailable(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{
                "storage.json": "{}",
                "workers.json": "{",
                "coverage.json": "{}",
            })
            result = QUALIFY["judge"](root)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("warning", result["operational"])
            self.assertTrue(result["unavailable"])

    def test_contradictory_role_observations_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"readback.json": json.dumps([
                role("api"),
                role("api", source=OTHER),
                role("ingestor"),
                role("worker"),
                role("edge"),
            ])})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("contradictory" in item for item in result["failures"]))

    def test_mixed_revisions_fail_without_authorization(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"readback.json": json.dumps([
                role("api"),
                role("ingestor", source=OTHER),
                role("worker"),
                role("edge"),
            ])})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("do not share" in item or "does not match" in item for item in result["failures"]))

    def test_authorized_per_role_revisions_pass(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{
                "expected_sha": None,
                "expected_revisions.json": json.dumps({
                    "api": SHA,
                    "ingestor": OTHER,
                    "worker": SHA,
                    "edge": SHA,
                }),
                "readback.json": json.dumps([
                    role("api"),
                    role("ingestor", source=OTHER),
                    role("worker"),
                    role("edge"),
                    role("trust_worker"),
                    role("meilisearch", source=None),
                ]),
            })
            result = QUALIFY["judge"](root)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("ok", result["operational"])

    def test_healthy_deployment_with_unrelated_operational_warning(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"workers.json": json.dumps({
                "progressing": False,
                "idle": False,
                "coverage": "complete",
                "observed_at": stamp(),
            })})
            result = QUALIFY["judge"](root)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("warning", result["operational"])
            self.assertIn("worker progress is delayed", result["warnings"])


if __name__ == "__main__":
    unittest.main()
