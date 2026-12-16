from copy import deepcopy
import json
from pathlib import Path
import runpy
from subprocess import CompletedProcess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


observer = runpy.run_path(str(Path(__file__).with_name("observe-continuous-ingest.py")))
FAMILIES = observer["FAMILIES"]
evaluate = observer["evaluate"]
validate_budget = observer["validate_budget"]
AdmissionRecovery = observer["AdmissionRecovery"]


class ContinuousIngestObservationTest(unittest.TestCase):
    def setUp(self):
        self.budget = dict(epoch="fresh", postgres_container="a1234", postgres_system_id="42", mount_id="8:1",
                           meili_path="/var/lib/search", meili_baseline_bytes=7_509_438_464,
                           meili_growth_ceiling_bytes=250_000_000, meili_drain_bytes=30_000_000,
                           other_reserved_bytes=5_000_000_000,
                           families={name: dict(outstanding_and_peak_bytes=350_000_000, ceiling_bytes=1_000_000_000)
                                     for name in FAMILIES})
        self.sample = dict(postgres_system_id="42", mount_id="8:1", free=560_000_000_000,
                           pg_bytes=40_000_000, meili_bytes=7_510_438_464, retained_wal=7_331_000_000,
                           temporary_bytes=0, pending=0, qualification_held=True,
                           wal_position=50_000_000, monotonic=15,
                           tables={name: 40_960 for tables in FAMILIES.values() for name in tables})
        self.previous = dict(self.sample, monotonic=10, wal_position=40_000_000)
        validate_budget(self.budget)

    def test_meili_fixed_allocation_is_counted_once_and_measured_increment_is_bounded(self):
        self.assertEqual(evaluate(self.budget, self.sample, self.previous), ([], []))
        self.sample["meili_bytes"] = self.budget["meili_baseline_bytes"] + 220_000_000
        self.assertIn("meili-incremental-allocation", evaluate(self.budget, self.sample, self.previous)[0])
        self.sample["pg_bytes"] = 322_000_000_000
        self.assertIn("durable-ceiling", evaluate(self.budget, self.sample, self.previous)[0])

    def test_family_warning_and_affordable_migration_hold_include_outstanding_capacity(self):
        self.sample["tables"]["applied_stat_deltas"] = 400_000_000
        self.assertEqual(evaluate(self.budget, self.sample, self.previous), ([], ["claims"]))
        self.budget["families"]["claims"]["ceiling_bytes"] = 750_000_000
        self.assertIn("family-claims", evaluate(self.budget, self.sample, self.previous)[0])

    def test_rate_queue_mount_and_pressure_fail_closed(self):
        for field, value, reason in (
            ("mount_id", "9:3", "resource-identity"), ("pending", 10, "outstanding-derivation"),
            ("monotonic", 25, "generated-wal"), ("wal_position", 210_000_000, "generated-wal"),
            ("free", 105_999_999_999, "physical-reserve"), ("qualification_held", False, "qualification-fence"),
            ("retained_wal", 8_000_000_000, "retained-wal-or-temp"), ("temporary_bytes", 1 << 30, "retained-wal-or-temp"),
        ):
            with self.subTest(field=field):
                sample = dict(self.sample)
                sample[field] = value
                self.assertIn(reason, evaluate(self.budget, sample, self.previous)[0])
        self.assertIn("no-comparable-wal-sample", evaluate(self.budget, self.sample, None)[0])

    def test_missing_relation_and_missing_family_review_cannot_admit(self):
        sample = deepcopy(self.sample)
        sample["tables"]["trusted_profile_discovery_candidates"] = None
        with self.assertRaises(ValueError):
            evaluate(self.budget, sample, self.previous)
        del self.budget["families"]["sql_search"]
        with self.assertRaises(ValueError):
            validate_budget(self.budget)

    def test_capture_preserves_the_combined_queue_count_and_reports_its_parts(self):
        counts = dict(derivation=3, search=2, author_analytics=0, profile_statistics=5)
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            budget = dict(self.budget, mount_id=observer["identity"](directory), meili_path=temporary)
            postgres = CompletedProcess([], 0, stdout=json.dumps(dict(outstanding_queues=counts)))
            meili = CompletedProcess([], 0, stdout="7509438464\tfixture\n")
            with patch("subprocess.run", side_effect=[postgres, meili]):
                sample = observer["capture"](budget, directory)
        self.assertEqual(sample["pending"], 10)
        self.assertEqual(sample["outstanding_queues"], counts)

    def test_queue_drain_reopens_at_low_watermark_with_healthy_resources(self):
        recovery = AdmissionRecovery()
        self.assertFalse(recovery.observe([], 0))
        self.assertFalse(recovery.observe([], 0))
        self.assertTrue(recovery.observe([], 0))
        self.assertFalse(recovery.observe(["outstanding-derivation"], 10))
        self.assertFalse(recovery.observe([], 9))
        self.assertTrue(recovery.observe([], 5))
        self.assertTrue(recovery.observe([], 9))
        self.assertFalse(recovery.observe(["outstanding-derivation"], 10))

    def test_queue_between_watermarks_keeps_existing_recovery(self):
        recovery = AdmissionRecovery()
        self.assertFalse(recovery.observe(["outstanding-derivation"], 10))
        self.assertFalse(recovery.observe([], 6))
        self.assertFalse(recovery.observe([], 6))
        self.assertTrue(recovery.observe([], 6))

    def test_unavailable_or_unsafe_resources_require_fresh_confirmation(self):
        for unsafe in ("measurement-unavailable", "generated-wal", "qualification-fence"):
            with self.subTest(unsafe=unsafe):
                recovery = AdmissionRecovery()
                for _ in range(3):
                    recovery.observe([], 0)
                self.assertFalse(recovery.observe(["outstanding-derivation"], 10))
                self.assertFalse(recovery.observe([unsafe, "outstanding-derivation"], 10))
                self.assertFalse(recovery.observe([], 0))
                self.assertFalse(recovery.observe([], 0))
                self.assertTrue(recovery.observe([], 0))


if __name__ == "__main__":
    unittest.main()
