import io
import json
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock
import runpy


HERE = Path(__file__).parent
QUALIFY = runpy.run_path(str(HERE / "qualify-production.py"))
COLLECT = runpy.run_path(str(HERE / "collect-production-evidence.py"))
SHA = "a" * 40
OTHER = "b" * 40
NOW = datetime(2026, 12, 20, 20, 0, tzinfo=timezone.utc)


def stamp(delta: timedelta = timedelta()) -> str:
    return (NOW + delta).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def wall_stamp(delta: timedelta = timedelta()) -> str:
    return (datetime.now(timezone.utc) + delta).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def role(name, source=SHA, health="healthy", count=1, observed_at=None, stale=None):
    row = {
        "role": name,
        "source": source,
        "health": health,
        "runtime": {},
        "observed_at": stamp() if observed_at is None else observed_at,
    }
    if count is not None:
        row["container_count"] = count
    if stale is not None:
        row["stale"] = stale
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


def live_roles(observed_at, stale=None):
    return [
        role("api", observed_at=observed_at, stale=stale),
        role("ingestor", observed_at=observed_at, stale=stale),
        role("worker", observed_at=observed_at, stale=stale),
        role("edge", observed_at=observed_at, stale=stale),
        role("trust_worker", observed_at=observed_at, stale=stale),
        role("meilisearch", source=None, observed_at=observed_at, stale=stale),
    ]


class FakeHTTPResponse:
    def __init__(self, payload):
        self.payload = json.dumps(payload).encode()

    def read(self):
        return self.payload

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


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

    def test_stale_roles_and_null_operational_evidence_are_rejected(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            stale = stamp(timedelta(days=-20))
            write_fixture(root, **{
                "readback.json": json.dumps(live_roles(stale, stale=True)),
                "storage.json": "null",
                "workers.json": "null",
                "coverage.json": "null",
            })
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertNotEqual("ok", result["operational"])
            self.assertTrue(any("stale" in item for item in result["failures"]))
            self.assertTrue(any("unavailable" in item for item in result["warnings"]))
            self.assertTrue(result["unavailable"])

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

    def test_missing_role_timestamps_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            rows = live_roles(stamp())
            for row in rows:
                row.pop("observed_at")
            write_fixture(root, **{"readback.json": json.dumps(rows)})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("timestamp is missing" in item for item in result["failures"]))

    def test_future_role_observations_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"readback.json": json.dumps(live_roles(stamp(timedelta(hours=2))))})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("future-dated" in item for item in result["failures"]))

    def test_unknown_role_names_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            rows = live_roles(stamp())
            rows.append(role("sidecar"))
            write_fixture(root, **{"readback.json": json.dumps(rows)})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("unknown serving role" in item for item in result["failures"]))

    def test_invalid_container_counts_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            rows = live_roles(stamp())
            rows[0]["container_count"] = "1"
            write_fixture(root, **{"readback.json": json.dumps(rows)})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("container count is malformed" in item for item in result["failures"]))

    def test_missing_required_roles_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"readback.json": json.dumps([
                role("api"),
                role("ingestor"),
                role("worker"),
            ])})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("edge serving identity is unavailable" in item for item in result["failures"]))

    def test_enabled_optional_role_with_unavailable_identity_warns(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            rows = live_roles(stamp())
            rows[4]["source"] = None
            write_fixture(root, **{"readback.json": json.dumps(rows)})
            result = QUALIFY["judge"](root)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("warning", result["operational"])
            self.assertTrue(any("trust_worker serving identity is unavailable" in item for item in result["warnings"]))

    def test_contradictory_expected_sha_and_manifest_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{
                "expected_revisions.json": json.dumps({
                    "api": SHA,
                    "ingestor": OTHER,
                    "worker": SHA,
                    "edge": SHA,
                }),
            })
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("contradicts" in item for item in result["failures"]))

    def test_invalid_disabled_role_declarations_fail(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"disabled_roles.json": json.dumps(["api"])})
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("cannot be disabled" in item for item in result["failures"]))

    def test_malformed_monitor_coverage_warns(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"coverage.json": json.dumps({
                "observed_at": stamp(),
                "monitors": ["nostrmash-api"],
            })})
            result = QUALIFY["judge"](root)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("warning", result["operational"])
            self.assertTrue(any("malformed" in item for item in result["warnings"]))

    def test_unrecognized_statuses_fail_or_warn(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            rows = live_roles(stamp())
            rows[0]["health"] = "mystery"
            write_fixture(root, **{
                "readback.json": json.dumps(rows),
                "coverage.json": json.dumps({
                    "observed_at": stamp(),
                    "monitors": [{"id": "nostrmash-api", "status": "mystery"}],
                }),
            })
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("health is unavailable" in item for item in result["failures"]))
            self.assertTrue(any("unrecognized" in item for item in result["warnings"]))

    def test_invalid_json_fails_closed(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"readback.json": "{", "health.json": "["})
            result = QUALIFY["safe_judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertNotEqual("ok", result["operational"])

    def test_live_mode_rejects_historical_fixture_clock(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root)
            result = QUALIFY["judge"](root, live=True)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("historical fixture clock" in item for item in result["failures"]))

    def test_missing_operational_evidence_cannot_be_operationally_healthy(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{
                "storage.json": None,
                "workers.json": None,
                "coverage.json": None,
            })
            result = QUALIFY["judge"](root)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("warning", result["operational"])
            self.assertTrue(result["unavailable"])

    def test_failed_collection_cannot_qualify(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{
                "collection.json": json.dumps({"status": "failed", "live": True, "observed_at": stamp()}),
            })
            result = QUALIFY["judge"](root)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("did not complete" in item for item in result["failures"]))


class CollectAndQualifyTest(unittest.TestCase):
    def collect(self, out: Path, rows, storage=None, workers=None, coverage=None, fail_readback=False):
        def fake_readback(*args, **kwargs):
            if fail_readback:
                raise subprocess.CalledProcessError(1, args[0])
            return json.dumps(rows)

        def fake_urlopen(request, timeout=5):
            if request.full_url.endswith("/ready"):
                return FakeHTTPResponse({"status": "ready"})
            return FakeHTTPResponse({"status": "ok"})

        argv = [
            "collect-production-evidence.py",
            "--expected-sha", SHA,
            "--project", "nostrmash",
            "--api-url", "https://api.example.test",
            "--out", str(out),
        ]
        if storage:
            argv.extend(["--storage", str(storage)])
        if workers:
            argv.extend(["--workers", str(workers)])
        if coverage:
            argv.extend(["--coverage", str(coverage)])
        with mock.patch.object(COLLECT["subprocess"], "check_output", side_effect=fake_readback), \
                mock.patch.object(COLLECT["urllib"].request, "urlopen", side_effect=fake_urlopen), \
                mock.patch.object(COLLECT["sys"], "argv", argv), \
                mock.patch("sys.stdout", new=io.StringIO()):
            COLLECT["main"]()

    def write_operational(self, root: Path, observed_at: str):
        storage = root / "src-storage.json"
        workers = root / "src-workers.json"
        coverage = root / "src-coverage.json"
        storage.write_text(json.dumps({"level": "normal", "observation": "current", "observed_at": observed_at}))
        workers.write_text(json.dumps({
            "progressing": True,
            "idle": False,
            "coverage": "complete",
            "observed_at": observed_at,
        }))
        coverage.write_text(json.dumps({
            "observed_at": observed_at,
            "monitors": [{"id": "nostrmash-api", "status": "healthy"}],
        }))
        return storage, workers, coverage

    def test_current_collected_evidence_passes(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            out = root / "evidence"
            current = wall_stamp()
            storage, workers, coverage = self.write_operational(root, current)
            self.collect(out, live_roles(current), storage, workers, coverage)
            result = QUALIFY["judge"](out, live=True)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("ok", result["operational"])
            self.assertEqual("collected", json.loads((out / "collection.json").read_text())["status"])
            self.assertFalse((out / "now").exists())

    def test_collector_preserves_stale_readback_timestamps(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            out = root / "evidence"
            stale = wall_stamp(timedelta(days=-20))
            current = wall_stamp()
            storage, workers, coverage = self.write_operational(root, current)
            self.collect(out, live_roles(stale, stale=True), storage, workers, coverage)
            collected = json.loads((out / "readback.json").read_text())
            self.assertTrue(all(row["observed_at"] == stale for row in collected))
            result = QUALIFY["judge"](out, live=True)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("stale" in item for item in result["failures"]))

    def test_null_operational_files_warn_after_collection(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            out = root / "evidence"
            current = wall_stamp()
            storage = root / "src-storage.json"
            workers = root / "src-workers.json"
            coverage = root / "src-coverage.json"
            storage.write_text("null\n")
            workers.write_text("null\n")
            coverage.write_text("null\n")
            self.collect(out, live_roles(current), storage, workers, coverage)
            self.assertEqual("null", (out / "storage.json").read_text().strip())
            result = QUALIFY["judge"](out, live=True)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("warning", result["operational"])
            self.assertTrue(result["unavailable"])

    def test_failed_collection_does_not_leave_a_successful_qualification(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            out = root / "evidence"
            out.mkdir()
            write_fixture(out)
            (out / "collection.json").write_text(json.dumps({
                "status": "collected",
                "live": True,
                "observed_at": wall_stamp(),
            }))
            with self.assertRaises(SystemExit):
                self.collect(out, live_roles(wall_stamp()), fail_readback=True)
            collection = json.loads((out / "collection.json").read_text())
            self.assertEqual("failed", collection["status"])
            result = QUALIFY["judge"](out, live=True)
            self.assertEqual("fail", result["correctness"])
            self.assertTrue(any("did not complete" in item for item in result["failures"]))

    def test_collector_does_not_relabel_copied_operational_timestamps(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            out = root / "evidence"
            current = wall_stamp()
            stale = wall_stamp(timedelta(hours=-3))
            storage, workers, coverage = self.write_operational(root, stale)
            self.collect(out, live_roles(current), storage, workers, coverage)
            copied = json.loads((out / "storage.json").read_text())
            self.assertEqual(stale, copied["observed_at"])
            result = QUALIFY["judge"](out, live=True)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("warning", result["operational"])
            self.assertTrue(any("storage pressure observation is stale" in item for item in result["warnings"]))


if __name__ == "__main__":
    unittest.main()
