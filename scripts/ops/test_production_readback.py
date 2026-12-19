import json
from pathlib import Path
import runpy
import sqlite3
import subprocess
import tempfile
import unittest


HERE = Path(__file__).parent
READBACK = runpy.run_path(str(HERE / "production-readback.py"))
STAGE = runpy.run_path(str(HERE / "stage-telegram-rotation.py"))
EVIDENCE = runpy.run_path(str(HERE / "audit-reply-publication.py"))
FIXTURE = "123456789:synthetic_credential_for_tests_only"


class ProductionReadbackTest(unittest.TestCase):
    def test_only_selected_typed_fields_are_emitted(self):
        record = {
            "Config": {"Env": [f"ALERTMANAGER_TELEGRAM_BOT_TOKEN={FIXTURE}",
                               f"DATABASE_URL={FIXTURE}", f"DISPLAY_NAME={FIXTURE}",
                               f"WORKER_PROFILE_STATS_SWEEPER_CONCURRENCY={FIXTURE}",
                               "WORKER_CONCURRENCY=2", "SOURCE_COMMIT=" + "a" * 40]},
            "State": {"Health": {"Status": "healthy", "Log": [{"Output": FIXTURE}]}},
            "Labels": {"irrelevant": FIXTURE},
        }
        result = READBACK["summarize"]("worker", record)
        self.assertEqual(result, {"role": "worker", "source": "a" * 40, "health": "healthy",
                                  "runtime": {"WORKER_CONCURRENCY": "2"}})
        self.assertNotIn(FIXTURE, json.dumps(result))

    def test_values_in_identity_fields_never_bypass_type_checks(self):
        result = READBACK["summarize"]("api", {"Config": {"Env": [f"SOURCE_COMMIT={FIXTURE}"]},
                                                "State": {"Health": {"Status": FIXTURE}}})
        self.assertIsNone(result["source"])
        self.assertEqual("unknown", result["health"])

    def test_token_staging_uses_exclusive_private_file(self):
        with tempfile.TemporaryDirectory() as work:
            directory = Path(work) / "rotation"
            STAGE["stage_token"](directory, FIXTURE)
            staged = directory / "replacement"
            self.assertEqual(0o700, directory.stat().st_mode & 0o777)
            self.assertEqual(0o600, staged.stat().st_mode & 0o777)
            with self.assertRaises(FileExistsError):
                STAGE["stage_token"](directory, FIXTURE + "_revision")
            self.assertEqual(FIXTURE + "\n", staged.read_text())

    def test_review_audit_reports_drift_without_exporting_identities(self):
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "review.sqlite"
            a, b, fingerprint = "a" * 64, "b" * 64, "c" * 64
            with sqlite3.connect(path) as db:
                db.execute("CREATE TABLE candidates(author, fingerprint, decision)")
                db.execute("INSERT INTO candidates VALUES (?, ?, 'confirmed'), (?, ?, 'pending')", (a, fingerprint, b, fingerprint))
                db.execute("CREATE TABLE account_reviews(author, active)")
                db.execute("INSERT INTO account_reviews VALUES (?, 1)", (b,))
            desired = EVIDENCE["review_snapshot"](path)
            result = EVIDENCE["compare"](desired, (set(), {(a,)}))
            self.assertEqual({"reviewed": 1, "published": 0, "unpublished": 1, "no_longer_reviewed": 0}, result["reply_patterns"])
            self.assertEqual({"reviewed": 1, "published": 1, "unpublished": 1, "no_longer_reviewed": 1}, result["account_reviews"])
            for identity in (a, b, fingerprint):
                self.assertNotIn(identity, json.dumps(result))

    def test_receiver_filters_both_streams_and_preserves_service_exit(self):
        wrapper = HERE.parent.parent / "observability/alertmanager/telegram-log-filter.sh"
        result = subprocess.run(["sh", str(wrapper), "sh", "-c",
                                 'printf "%s\\n" "$1"; printf "transport error %s\\n" "$1" >&2; exit 7',
                                 "fixture", FIXTURE], text=True, capture_output=True, timeout=5)
        self.assertEqual(7, result.returncode)
        self.assertNotIn(FIXTURE, result.stdout + result.stderr)
        self.assertIn("transport error [telegram-token-redacted]", result.stdout)
        self.assertEqual(2, result.stdout.count("[telegram-token-redacted]"))


if __name__ == "__main__":
    unittest.main()
