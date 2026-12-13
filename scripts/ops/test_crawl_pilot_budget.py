import runpy
import unittest
from pathlib import Path

calculate = runpy.run_path(Path(__file__).with_name("crawl-pilot-budget.py"))["calculate"]


def fixture():
    values = {
        "disk_recovery_reserve_bytes": 100_000_000_000,
        "minimum_runway_days": 7,
        "available_disk_bytes": 100_001_000_000,
        "projected_other_growth_per_day_bytes": 10_000,
        "additional_retained_wal_peak_bytes": 20_000,
        "inflight_drain_bytes": 10_000,
        "worst_permanent_bytes_per_author": 100,
        "safe_total_edges": 1100,
        "current_edges": 100,
        "worst_new_edges_per_author": 5,
        "worst_wal_bytes_per_author": 100,
        "worst_traffic_bytes_per_author": 100,
        "worst_relay_requests_per_author": 2,
    }
    for period, multiplier in [("hour", 1), ("day", 10)]:
        values.update({
            f"safe_wal_per_{period}_bytes": 2000 * multiplier,
            f"background_wal_p99_per_{period}_bytes": 900 * multiplier,
            f"wal_variation_and_drain_per_{period}_bytes": 100 * multiplier,
            f"relay_bytes_per_{period}": 3000 * multiplier,
            f"relay_requests_per_{period}": 100 * multiplier,
            f"safe_claims_per_{period}": 40 * multiplier,
        })
    return values


class BudgetTest(unittest.TestCase):
    def test_components_and_binding_limit(self):
        budget = calculate(fixture())
        self.assertEqual(budget["available_growth_bytes"], 900_000)
        self.assertEqual(budget["disk_shortfall_bytes"], 0)
        self.assertEqual(budget["total_author_budget"], 200)
        self.assertEqual(budget["rates"]["hour"]["max_claims"], 10)
        self.assertEqual(budget["rates"]["day"]["max_claims"], 100)

    def test_day_request_ceiling_binds_hour(self):
        budget = calculate(dict(fixture(), relay_requests_per_day=6))
        self.assertEqual(budget["rates"]["hour"]["max_claims"], 3)
        self.assertEqual(budget["rates"]["day"]["max_claims"], 3)

    def test_older_inputs_assume_no_concurrent_maintenance(self):
        explicit_zero = dict(fixture(), additional_temporary_maintenance_peak_bytes=0)
        self.assertEqual(calculate(fixture()), calculate(explicit_zero))

    def test_temporary_space_reduces_disk_budget_independently_of_wal_rate(self):
        budget = calculate(dict(fixture(), additional_temporary_maintenance_peak_bytes=897_000))
        self.assertEqual(budget["disk_holds_bytes"], {
            "recovery_reserve": 100_000_000_000,
            "other_growth_over_runway": 70_000,
            "additional_retained_wal_peak": 20_000,
            "additional_temporary_maintenance_peak": 897_000,
            "inflight_drain": 10_000,
        })
        self.assertEqual(budget["available_growth_bytes"], 3_000)
        self.assertEqual(budget["disk_author_budget"], 30)
        self.assertEqual(budget["trust_author_budget"], 200)
        self.assertEqual(budget["rates"]["day"]["limit_by_resource"]["wal"], 100)
        self.assertEqual(budget["rates"]["day"]["max_claims"], 30)

    def test_simultaneous_holds_can_exhaust_shared_disk(self):
        budget = calculate(dict(fixture(), additional_temporary_maintenance_peak_bytes=900_001))
        self.assertEqual(budget["available_growth_bytes"], 0)
        self.assertEqual(budget["disk_shortfall_bytes"], 1)
        self.assertFalse(budget["has_positive_capacity_estimate"])

    def test_temporary_space_requires_nonnegative_bytes_when_supplied(self):
        for invalid in (-1, True, None, "30000000000", 1.5):
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(ValueError, "additional_temporary_maintenance_peak_bytes"):
                    calculate(dict(fixture(), additional_temporary_maintenance_peak_bytes=invalid))

    def test_insufficient_reserved_capacity(self):
        for delta in [{"disk_recovery_reserve_bytes": 200_000_000_000},
                      {"safe_total_edges": 99},
                      {"background_wal_p99_per_hour_bytes": 2000}]:
            self.assertFalse(calculate(dict(fixture(), **delta))["has_positive_capacity_estimate"])

    def test_unmeasured_and_boolean_rejected(self):
        input_data = fixture()
        del input_data["current_edges"]
        with self.assertRaises(KeyError):
            calculate(input_data)
        with self.assertRaises(ValueError):
            calculate(dict(fixture(), current_edges=True))
