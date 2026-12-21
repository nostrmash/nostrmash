import io
import json
import runpy
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock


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


def write_fixture(root: Path, observed_at=None, **overrides):
    observed_at = stamp() if observed_at is None else observed_at
    files = {
        "now": stamp() + "\n",
        "expected_sha": SHA + "\n",
        "readback.json": json.dumps(live_roles(observed_at)),
        "health.json": json.dumps({"status": "ok", "observed_at": observed_at}),
        "ready.json": json.dumps({"status": "ready", "observed_at": observed_at}),
        "storage.json": json.dumps({"level": "normal", "observation": "current", "observed_at": observed_at}),
        "workers.json": json.dumps({
            "progressing": True,
            "idle": False,
            "coverage": "complete",
            "observed_at": observed_at,
        }),
        "coverage.json": json.dumps({
            "observed_at": observed_at,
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


def run_qualification(root: Path, *flags: str) -> tuple[int, dict]:
    result = subprocess.run(
        [sys.executable, "-B", str(HERE / "qualify-production.py"), "--fixture", str(root), "--json", *flags],
        capture_output=True,
        text=True,
        timeout=10,
    )
    return result.returncode, json.loads(result.stdout)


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


class LiveCollectionTest(unittest.TestCase):
    def test_invalid_collection_records_fail(self):
        current = wall_stamp()
        completed = {"status": "collected", "live": True, "observed_at": current}
        cases = {
            "missing": (None, "live qualification requires collection.json"),
            "null": ("null", "collection record must be a JSON object"),
            "empty object": ("{}", "collection record must have live set to true"),
            "array": ("[]", "collection record must be a JSON object"),
            "invalid syntax": ("{", "malformed JSON"),
            "non-JSON constant": ('{"extra": NaN, ' + json.dumps(completed)[1:], "malformed JSON"),
            "duplicate live marker": ('{"live": false, ' + json.dumps(completed)[1:], "malformed JSON"),
            "missing live marker": (
                json.dumps({"status": "collected", "observed_at": current}), "live set to true",
            ),
            "false live marker": (json.dumps(dict(completed, live=False)), "live set to true"),
            "string live marker": (json.dumps(dict(completed, live="true")), "live set to true"),
            "numeric live marker": (json.dumps(dict(completed, live=1)), "live set to true"),
            "missing status": (json.dumps({"live": True, "observed_at": current}), "did not complete"),
            "collecting": (json.dumps(dict(completed, status="collecting")), "did not complete"),
            "failed": (json.dumps(dict(completed, status="failed")), "did not complete"),
            "missing completion": (
                json.dumps({"status": "collected", "live": True}), "timestamp is missing or malformed",
            ),
            "invalid completion": (
                json.dumps(dict(completed, observed_at="invalid")), "timestamp is missing or malformed",
            ),
            "completion without timezone": (
                json.dumps(dict(completed, observed_at=current.removesuffix("Z"))), "timestamp is missing or malformed",
            ),
            "stale completion": (
                json.dumps(dict(completed, observed_at=wall_stamp(timedelta(minutes=-16)))), "completion is stale",
            ),
            "future completion": (
                json.dumps(dict(completed, observed_at=wall_stamp(timedelta(minutes=2)))), "completion is future-dated",
            ),
            "explicitly stale completion": (json.dumps(dict(completed, stale=True)), "completion is stale"),
        }
        for name, (record, failure) in cases.items():
            modes = (("--live",), ()) if record is not None else (("--live",),)
            for flags in modes:
                with self.subTest(case=name, mode=flags), tempfile.TemporaryDirectory() as work:
                    root = Path(work)
                    write_fixture(root, current, now=None, **{"collection.json": record})
                    code, result = run_qualification(root, *flags)
                    self.assertEqual(1, code, result)
                    self.assertEqual("fail", result["correctness"])
                    self.assertTrue(any(failure in item for item in result["failures"]), result)

    def test_malformed_collection_cannot_enable_fixture_clock(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            write_fixture(root, **{"collection.json": "null"})
            code, result = run_qualification(root)
            self.assertEqual(1, code, result)
            self.assertEqual("fail", result["correctness"])
            self.assertIn("historical fixture clock cannot be used for live qualification", result["failures"])

    def test_historical_fixture_without_collection_passes(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            historical = stamp(timedelta(days=-30))
            write_fixture(root, historical, now=historical)
            code, result = run_qualification(root)
            self.assertEqual(0, code, result)
            self.assertEqual("pass", result["correctness"])
            self.assertEqual("ok", result["operational"])


class CollectAndQualifyTest(unittest.TestCase):
    def collect(self, out: Path, rows, storage=None, workers=None, coverage=None, readback_error=None):
        def fake_readback(*args, **kwargs):
            if readback_error is not None:
                raise readback_error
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
            for flags in (("--live",), ()):
                with self.subTest(mode=flags):
                    code, result = run_qualification(out, *flags)
                    self.assertEqual(0, code, result)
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

    def test_unsuccessful_collection_blocks_reuse_of_successful_evidence(self):
        cases = (
            ("failed", subprocess.CalledProcessError(1, "production-readback.py"), SystemExit),
            ("collecting", KeyboardInterrupt(), KeyboardInterrupt),
        )
        for status, error, raised in cases:
            with self.subTest(status=status), tempfile.TemporaryDirectory() as work:
                root = Path(work)
                out = root / "evidence"
                current = wall_stamp()
                storage, workers, coverage = self.write_operational(root, current)
                self.collect(out, live_roles(current), storage, workers, coverage)
                with self.assertRaises(raised):
                    self.collect(out, live_roles(current), readback_error=error)
                collection = json.loads((out / "collection.json").read_text())
                self.assertEqual(status, collection["status"])
                code, result = run_qualification(out, "--live")
                self.assertEqual(1, code, result)
                self.assertEqual("fail", result["correctness"])
                self.assertEqual(["evidence collection did not complete"], result["failures"])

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
