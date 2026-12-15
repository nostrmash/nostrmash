import runpy
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

evaluate = runpy.run_path(Path(__file__).with_name("storage-pressure-shadow.py"))["evaluate"]
NOW = datetime(2026, 12, 15, 10, 11, tzinfo=timezone.utc)
GB = 10**9


def observed(at=NOW, low=180):
    return {
        "sample": dict(
            filesystem_at=at.isoformat(), database_at=at.isoformat(), shared_at=at.isoformat(),
            mount_id="root", available_bytes=max(180, low) * GB,
            recent_comparable_low_bytes=int(low * GB), database_level=0, database_bytes=403 * GB,
            retained_wal_bytes=6 * GB, visible_temp_bytes=0, generated_wal_bytes_per_second=2_000_000,
            meili_bytes=35 * GB, other_shared_bytes=43 * GB,
        ),
        "budget": dict(
            mount_id="root", reviewed_at=at.isoformat(), recovery_reserve_bytes=100 * GB,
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
        data["budget"]["reservations"] = [dict(owner="ops", heartbeat_at=NOW.isoformat(), remaining_peak_bytes=2 * GB)]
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
