import runpy
from pathlib import Path
import unittest


worksheet = runpy.run_path(str(Path(__file__).with_name("check-bootstrap-family-budget.py")))
check = worksheet["check"]


class BootstrapFamilyBudgetTest(unittest.TestCase):
    def setUp(self):
        self.ticket = dict(epoch="fresh", mount_id="8:1", max_disk_bytes=1_000_000_000,
                           drain_disk_bytes=250_000_000, min_available_bytes=100_000_000_000)
        self.families = {
            name: dict(allocated_bytes=50_000_000, outstanding_derivation_bytes=0,
                       this_ticket_bytes=0, in_flight_ticket_derivation_bytes=0,
                       affordable_migration_ceiling_bytes=1_000_000_000)
            for name in worksheet["FAMILIES"]
        }
        self.observed = dict(epoch="fresh", mount_id="8:1", available_bytes=130_000_000_000,
                             other_reserved_bytes=5_000_000_000, scratch_and_other_growth_bytes=250_000_000,
                             drain_scratch_bytes=50_000_000, families=self.families)

    def test_warns_before_the_hard_fence_with_queued_and_new_rows_included(self):
        self.families["claims"].update(allocated_bytes=725_000_000, outstanding_derivation_bytes=10_000_000,
                                      this_ticket_bytes=20_000_000, in_flight_ticket_derivation_bytes=15_000_000)
        result = check(self.ticket, self.observed)
        self.assertTrue(result["fits"])
        self.assertEqual(result["warning_families"], ["claims"])
        self.assertEqual(result["projected_family_bytes"]["claims"], 755_000_000)
        self.assertEqual(result["projected_ticket_bytes"], 280_000_000)

    def test_uses_the_lower_migration_ceiling_at_equality(self):
        self.families["relay"].update(allocated_bytes=400_000_000, this_ticket_bytes=20_000_000,
                                     affordable_migration_ceiling_bytes=420_000_000)
        result = check(self.ticket, self.observed)
        self.assertFalse(result["fits"])
        self.assertIn("relay reaches its allocation fence", result["reasons"])

    def test_preexisting_engine_allocation_never_authorizes_new_growth_at_its_fence(self):
        self.families["meili"]["allocated_bytes"] = 7_508_000_000
        result = check(self.ticket, self.observed)
        self.assertTrue(result["fits"])
        self.assertIn("meili", result["warning_families"])
        self.families["meili"]["this_ticket_bytes"] = 1
        self.assertFalse(check(self.ticket, self.observed)["fits"])

    def test_explicit_engine_baseline_counts_new_growth_and_all_physical_capacity(self):
        baseline = 7_509_438_464
        self.observed["meili_growth_budget"] = dict(physical_baseline_bytes=baseline,
                                                   incremental_limit_bytes=250_000_000)
        self.observed["postgres_allocated_bytes"] = 100_000_000_000
        self.families["meili"].update(allocated_bytes=baseline + 210_000_000,
                                     outstanding_derivation_bytes=14_000_000,
                                     this_ticket_bytes=20_000_000)
        result = check(self.ticket, self.observed)
        self.assertTrue(result["fits"])
        self.assertIn("meili", result["warning_families"])
        self.assertEqual(result["projected_family_bytes"]["meili"], baseline + 244_000_000)
        self.families["meili"]["this_ticket_bytes"] += 6_000_000
        self.assertIn("meili reaches its incremental physical allocation fence",
                      check(self.ticket, self.observed)["reasons"])
        self.families["meili"]["this_ticket_bytes"] = 1
        self.observed["postgres_allocated_bytes"] = 322_020_000_000
        self.assertIn("the ticket would reach the normal durable storage ceiling",
                      check(self.ticket, self.observed)["reasons"])

    def test_space_below_the_search_baseline_does_not_increase_the_growth_budget(self):
        self.observed["meili_growth_budget"] = dict(physical_baseline_bytes=7_509_438_464,
                                                   incremental_limit_bytes=250_000_000)
        self.observed["postgres_allocated_bytes"] = 100_000_000
        self.families["meili"].update(allocated_bytes=7_000_000_000, this_ticket_bytes=250_000_000)
        self.assertIn("meili reaches its incremental physical allocation fence",
                      check(self.ticket, self.observed)["reasons"])

    def test_counts_drain_across_families_and_existing_reservations(self):
        self.observed["available_bytes"] = 105_999_999_999
        self.families["canonical"]["outstanding_derivation_bytes"] = 120_000_000
        self.families["claims"].update(this_ticket_bytes=100_000_000, in_flight_ticket_derivation_bytes=100_000_000)
        result = check(self.ticket, self.observed)
        self.assertFalse(result["fits"])
        self.assertIn("the ticket and other commitments would breach physical reserve", result["reasons"])
        self.assertIn("outstanding derivation exceeds the reserved drain bytes", result["reasons"])


if __name__ == "__main__":
    unittest.main()
