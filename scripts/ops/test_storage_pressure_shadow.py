import runpy
from unittest.mock import patch
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

guard = runpy.run_path(Path(__file__).with_name("storage-pressure-shadow.py"))
evaluate = guard["evaluate"]
collect_root = guard["collect_root"]
NOW = datetime(2026, 12, 15, 10, 11, tzinfo=timezone.utc)
GB = 10**9


def observed(at=NOW, low=180):
    return {
        "sample": dict(
            filesystem_at=at.isoformat(), database_at=at.isoformat(), shared_at=at.isoformat(),
            history_at=at.isoformat(), growth_at=at.isoformat(),
            mount_id="root", available_bytes=max(180, low) * GB,
            recent_comparable_low_bytes=int(low * GB), database_level=0, database_bytes=403 * GB,
            retained_wal_bytes=6 * GB, visible_temp_bytes=0, generated_wal_bytes_per_second=2_000_000,
            meili_bytes=35 * GB, other_shared_bytes=43 * GB,
        ),
        "budget": dict(
            mount_id="root", reviewed_at=at.isoformat(), reservations_at=at.isoformat(), recovery_reserve_bytes=100 * GB,
            growth_bytes_per_day=4_760_000_000, horizon_days=7,
            drain_bytes=2 * GB, ordinary_incremental_peak_bytes=3 * GB, recovery_clearance_bytes=5 * GB,
            retained_wal_ceiling_bytes=8 * GB, visible_temp_ceiling_bytes=3 * GB,
            wal_rate_ceiling_bytes_per_second=32_000_000, reservations=[],
        ),
        "operation": dict({"class": "deployment", "additional_peak_bytes": 4 * GB}),
    }


class StoragePressureShadowTests(unittest.TestCase):
    def test_audited_daily_low_denies_even_at_database_level_zero(self):
        data = observed(low=117.55)
        data["sample"]["available_bytes"] = 138_707_431_424
        actual = evaluate(data, NOW)
        self.assertEqual(-20_770_000_000, actual["operating_margin_bytes"])
        self.assertEqual("hold", actual["state"])
        self.assertFalse(actual["would_admit"])
        self.assertIn("continue", actual["essential_work"])
        self.assertEqual("would defer", actual["deferrable_work"])

    def test_admission_accounts_for_candidate_and_existing_reservations(self):
        data = observed()
        self.assertTrue(evaluate(data, NOW)["would_admit"])
        data["operation"]["additional_peak_bytes"] = 42 * GB
        self.assertFalse(evaluate(data, NOW)["would_admit"])
        data["operation"]["additional_peak_bytes"] = GB
        data["budget"]["reservations"] = [dict(id="r1", mount_id="root", owner="ops", heartbeat_at=NOW.isoformat(), remaining_peak_bytes=2 * GB)]
        result = evaluate(data, NOW)
        self.assertIn("heavy-operation-already-reserved", result["reasons"])
        data["budget"]["reservations"][0]["heartbeat_at"] = (NOW - timedelta(seconds=91)).isoformat()
        result = evaluate(data, NOW)
        self.assertIn("reservation-unreconciled", result["reasons"])
        self.assertEqual("hold", result["state"])

    def test_missing_stale_and_wrong_mount_never_admit(self):
        cases = {
            "database_at": "database-telemetry-stale",
            "shared_at": "shared-volume-telemetry-stale",
            "filesystem_at": "filesystem-unverified",
            "mount_id": "filesystem-unverified",
        }
        for key, reason in cases.items():
            with self.subTest(key=key):
                data = observed()
                data["sample"].pop(key)
                decision = evaluate(data, NOW)
                self.assertFalse(decision["would_admit"])
                self.assertIn(reason, decision["reasons"])

    def test_stale_history_and_distinct_reservation_identity(self):
        data = observed()
        data["budget"].pop("reservations_at")
        data["sample"]["growth_at"] = (NOW - timedelta(seconds=301)).isoformat()
        r = dict(id="r1", mount_id="root", owner="ops", heartbeat_at=NOW.isoformat(),
                 remaining_peak_bytes=2 * GB)
        data["budget"]["reservations"] = [r, r.copy()]
        result = evaluate(data, NOW)
        for reason in ("history-unverified", "reservation-inventory-stale", "reservation-unreconciled", "overlapping-heavy-operations"):
            self.assertIn(reason, result["reasons"])
        self.assertTrue(result["evaluation_ok"])
        self.assertFalse(result["start_permission"])
        self.assertFalse(result["would_admit"])

    def test_root_collector_checks_mount_and_span(self):
        import os
        from types import SimpleNamespace
        data = observed()
        device = Path("/").stat().st_dev
        data["budget"]["mount_id"] = f"{os.major(device)}:{os.minor(device)}"
        data["collector"] = {"workload_paths": {"postgres": "/", "meili": "/"}}
        gauge = "nostrmash_host_available_bytes"
        answers = {gauge: 180 * GB, f"timestamp({gauge})": NOW.timestamp(),
                   f"{gauge} offset 7d": 250 * GB,
                   f"timestamp({gauge} offset 7d)": NOW.timestamp() - 7 * 86400,
                   f"count_over_time({gauge}[7d])": 20160, f"count_over_time({gauge}[24h])": 2880,
                   f"min_over_time({gauge}[7d])": 165 * GB}
        def query(_, expression, __):
            return answers[expression]
        with patch("os.statvfs", return_value=SimpleNamespace(f_bavail=180 * GB, f_frsize=1)):
            collect_root(data, "http://local", NOW, query=query)
            self.assertEqual(165 * GB, data["sample"]["recent_comparable_low_bytes"])
            self.assertEqual(10 * GB, data["budget"]["growth_bytes_per_day"])
            self.assertFalse(evaluate(data, NOW)["start_permission"])
            answers[f"count_over_time({gauge}[7d])"] = 100
            with self.assertRaises(ValueError):
                collect_root(data, "http://local", NOW, query=query)

    def test_epoch_holds_heavy_work_and_requires_fresh_bounded_bootstrap_inputs(self):
        data = observed()
        data["epoch"] = dict(id="epoch-2", started_at=(NOW - timedelta(hours=2)).isoformat())
        data["sample"]["epoch_id"] = "epoch-2"
        self.assertIn("dataset-epoch-bootstrap-only", evaluate(data, NOW)["reasons"])
        data["operation"] = {"class": "bootstrap", "additional_peak_bytes": GB}
        data["budget"].update(visible_temp_ceiling_bytes=2**30,
                              wal_rate_ceiling_bytes_per_second=27_000_000)
        decision = evaluate(data, NOW)
        self.assertEqual([], decision["reasons"])
        self.assertTrue(decision["bootstrap_window"])
        self.assertTrue(decision["would_admit"])
        self.assertFalse(decision["start_permission"])
        data["sample"]["epoch_id"] = "epoch-1"
        data["operation"]["additional_peak_bytes"] = GB + 1
        data["budget"]["drain_bytes"] = 0
        data["budget"]["wal_rate_ceiling_bytes_per_second"] += 1
        self.assertTrue({"dataset-epoch-unverified", "bootstrap-peak-outside-budget",
                         "bootstrap-budget-incomplete", "bootstrap-telemetry-ceiling-outside-budget"}
                        <= set(evaluate(data, NOW)["reasons"]))

    def test_new_epoch_restarts_recovery_timer_without_clearing_pressure(self):
        data = observed()
        data["epoch"] = dict(id="epoch-2", started_at=(NOW - timedelta(hours=2)).isoformat())
        data["sample"]["epoch_id"] = "epoch-2"
        data["operation"] = {"class": "bootstrap", "additional_peak_bytes": GB}
        data["budget"].update(visible_temp_ceiling_bytes=2**30,
                              wal_rate_ceiling_bytes_per_second=27_000_000)
        previous = dict(mount_id="root", epoch_id="epoch-1", state="protect",
                        evaluated_at=(NOW - timedelta(seconds=30)).isoformat(),
                        recovery_since=(NOW - timedelta(minutes=16)).isoformat())
        decision = evaluate(data, NOW, previous)
        self.assertEqual("protect", decision["state"])
        self.assertEqual(NOW.isoformat(), decision["recovery_since"])

    def test_collector_does_not_consult_old_epoch_during_bootstrap(self):
        import os
        from types import SimpleNamespace
        data = observed()
        started = NOW - timedelta(seconds=300)
        data["epoch"] = dict(id="epoch-2", started_at=started.isoformat())
        device = Path("/").stat().st_dev
        data["budget"]["mount_id"] = f"{os.major(device)}:{os.minor(device)}"
        data["collector"] = {"workload_paths": {"postgres": "/", "meili": "/"}}
        gauge = "nostrmash_host_available_bytes"
        answers = {gauge: 180 * GB, f"timestamp({gauge})": NOW.timestamp() - 3,
                   f"count_over_time({gauge}[300s])": 10,
                   f"min_over_time({gauge}[300s])": 175 * GB}
        def query(_, expression, __):
            return answers[expression]
        with patch("os.statvfs", return_value=SimpleNamespace(f_bavail=180 * GB, f_frsize=1)):
            collect_root(data, "http://local", NOW, query=query)
            self.assertEqual(175 * GB, data["sample"]["recent_comparable_low_bytes"])
            self.assertEqual(4_760_000_000, data["budget"]["growth_bytes_per_day"])
            self.assertNotIn("epoch_id", data["sample"])
            answers[f"timestamp({gauge})"] = started.timestamp() - 1
            with self.assertRaises(ValueError):
                collect_root(data, "http://local", NOW, query=query)

    def test_independent_pg_brakes(self):
        for key, amount, reason in (
            ("database_level", 4, "pressure-hold"),
            ("retained_wal_bytes", 8 * GB, "retained-wal-ceiling"),
            ("visible_temp_bytes", 3 * GB, "visible-temp-ceiling"),
            ("generated_wal_bytes_per_second", 32_000_000, "generated-wal-ceiling"),
        ):
            with self.subTest(key=key):
                data = observed()
                data["sample"][key] = amount
                decision = evaluate(data, NOW)
                self.assertFalse(decision["would_admit"])
                self.assertIn(reason, decision["reasons"])

    def test_recovery_requires_consecutive_fresh_samples(self):
        data = observed()
        data["sample"]["available_bytes"] = 99 * GB
        previous = evaluate(data, NOW)
        self.assertEqual("protect", previous["state"])
        for minute in range(1, 17):
            at = NOW + timedelta(minutes=minute)
            previous = evaluate(observed(at), at, previous)
            self.assertEqual("hold" if minute == 16 else "protect", previous["state"])

        later = NOW + timedelta(hours=1)
        restarted = evaluate(observed(later), later, previous)
        self.assertEqual("hold", restarted["state"])
        self.assertEqual(later.isoformat(), restarted["recovery_since"])

    def test_emergency_exit_needs_operator(self):
        data = observed()
        data["sample"]["available_bytes"] = 51 * GB
        previous = evaluate(data, NOW)
        self.assertEqual("emergency", previous["state"])
        for minute in range(1, 17):
            at = NOW + timedelta(minutes=minute)
            previous = evaluate(observed(at), at, previous)
        self.assertEqual("emergency", previous["state"])
        at = NOW + timedelta(minutes=17)
        data = observed(at)
        data["budget"]["emergency_exit_approved"] = True
        self.assertEqual("protect", evaluate(data, at, previous)["state"])


if __name__ == "__main__":
    unittest.main()
