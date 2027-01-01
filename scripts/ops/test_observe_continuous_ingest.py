from copy import deepcopy
from datetime import datetime, timezone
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
WorkloadQueues = observer["WorkloadQueues"]
REVIEWED_QUEUES = {
    "foreground": dict(low=5, high=10, max_age_seconds=20),
    "author-analytics": dict(low=5, high=10, max_age_seconds=240),
    "profile-statistics": dict(low=20, high=100, max_age_seconds=240),
}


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

    def test_pinned_queue_policy_survives_restart_and_rejects_host_drift(self):
        policy_path = Path(__file__).with_name("continuous-ingest-queue-policy.json")
        load_budget = observer["load_budget"]
        with TemporaryDirectory() as temporary:
            budget_path = Path(temporary) / "budget.json"
            budget_path.write_text(json.dumps(self.budget))
            first = load_budget(budget_path, policy_path)
            self.assertEqual(first, load_budget(budget_path, policy_path))
            self.assertEqual(first["queue_budgets"]["search"], dict(high=20, low=5, max_age_seconds=20))
            for name in ("epoch", "mount_id", "postgres_system_id", "families"):
                self.assertEqual(first[name], self.budget[name])
            budget_path.write_text(json.dumps(first))
            self.assertEqual(first, load_budget(budget_path, policy_path))
            budget_path.write_text(json.dumps(dict(self.budget, queue_budgets=REVIEWED_QUEUES)))
            with self.assertRaisesRegex(ValueError, "disagree"):
                load_budget(budget_path, policy_path)
            with self.assertRaises(FileNotFoundError):
                load_budget(budget_path, Path(temporary) / "missing-policy.json")

    def test_resource_report_accounts_for_reservations_without_changing_hold_protocol(self):
        at = datetime(2026, 12, 16, 18, 30, tzinfo=timezone.utc)
        report = observer["resource_report"](self.budget, dict(self.sample, observed_at=at))
        self.assertEqual(report["observed_at"], at.isoformat())
        self.assertEqual(report["wal_position_bytes"], self.sample["wal_position"])
        self.assertEqual(report["retained_wal_bytes"], self.sample["retained_wal"])
        self.assertEqual(set(report["families"]), set(FAMILIES))
        self.assertEqual(report["families"]["graph_history"], dict(allocated_bytes=81_920,
                             committed_bytes=350_081_920, ceiling_bytes=1_000_000_000))
        self.assertNotIn("allow", report)
        self.assertNotIn("postgres_system_id", report)

    def test_meili_fixed_allocation_is_counted_once_and_measured_increment_is_bounded(self):
        self.assertEqual(evaluate(self.budget, self.sample, self.previous), ([], []))
        self.sample["meili_bytes"] = self.budget["meili_baseline_bytes"] + 220_000_000
        self.assertIn("meili-incremental-allocation", evaluate(self.budget, self.sample, self.previous)[0])
        self.sample["pg_bytes"] = 322_000_000_000
        self.assertIn("durable-ceiling", evaluate(self.budget, self.sample, self.previous)[0])

    def operating_policy(self):
        source = self.budget
        fields = ("epoch", "mount_id", "postgres_system_id", "postgres_container",
                  "meili_path", "other_reserved_bytes", "meili_drain_bytes")
        return dict({name: source[name] for name in fields}, version=1,
                    physical_reserve_bytes=100_000_000_000, durable_ceiling_bytes=330_000_000_000,
                    families={name: dict(outstanding_and_peak_bytes=row["outstanding_and_peak_bytes"],
                                         advisory_bytes=row["ceiling_bytes"])
                              for name, row in source["families"].items()})

    def load_operating(self, policy=None, *, enabled=True):
        queue = Path(__file__).with_name("continuous-ingest-queue-policy.json")
        with TemporaryDirectory() as temporary:
            path = Path(temporary) / "policy.json"
            path.write_text(json.dumps(self.operating_policy() if policy is None else policy))
            return observer["load_budget"](path, queue, operating=enabled)

    def test_operating_policy_restarts_without_transition_or_family_ceilings(self):
        budget = self.load_operating()
        self.assertEqual(self.load_operating(), budget)
        self.sample.update(pg_bytes=65_000_000_000, meili_bytes=8_000_000_000)
        self.sample["tables"]["events"] = 20_000_000_000
        holds, warnings = evaluate(budget, self.sample, self.previous)
        self.assertEqual(holds, [])
        self.assertIn("canonical", warnings)
        self.assertNotIn("transition_durable_ceiling_bytes", budget)
        sample = dict(self.sample, observed_at=datetime(2026, 12, 19, tzinfo=timezone.utc),
                      outstanding_queues={}, oldest_queue_seconds={})
        report = observer["resource_report"](budget, sample)
        self.assertEqual(set(report["families"]), set(FAMILIES))
        self.assertEqual(report["policy"], "operating-v1")
        self.assertEqual(report["families"]["canonical"]["advisory_bytes"], 1_000_000_000)
        self.assertNotIn("ceiling_bytes", report["families"]["canonical"])
        self.assertNotIn("meili_baseline_bytes", report)

    def test_operating_policy_preserves_capacity_pressure_and_work_commitments(self):
        budget = self.load_operating()
        work = observer["durable_commitment"](budget)
        available = 100_000_000_000 + budget["other_reserved_bytes"] + work
        committed = 330_000_000_000 - work - self.sample["meili_bytes"]
        sample = dict(self.sample, free=available - 1, pg_bytes=committed, retained_wal=8_000_000_000,
                      temporary_bytes=1 << 30, qualification_held=False, wal_position=10**9)
        holds, _ = evaluate(budget, sample, self.previous)
        self.assertEqual(set(holds), {"physical-reserve", "durable-ceiling", "postgres-ceiling", "retained-wal-or-temp",
                                      "qualification-fence", "generated-wal"})
        self.assertIn("no-comparable-wal-sample", evaluate(budget, self.sample, None)[0])
        self.assertEqual(evaluate(budget, dict(self.sample, mount_id="8:2"), self.previous)[0], ["resource-identity"])
        q = WorkloadQueues(budget["queue_budgets"])
        holds, _ = q.observe(dict(self.sample, outstanding_queues=dict(
            search=1, derivation=0, author_analytics=0, profile_statistics=0),
            oldest_queue_seconds=dict(search=20., derivation=0., author_analytics=0., profile_statistics=0.)))
        self.assertEqual(holds, ["queue-search-age"])

    def test_revoke_and_restart_do_not_reissue_graph_headroom(self):
        budget = self.load_operating()
        initial = observer["operating_capacity"](budget, self.sample)
        # Simulate live writes consuming all but the last byte while a
        # previously issued worker is outstanding and graph grants stop.
        sample = dict(self.sample, pg_bytes=self.sample["pg_bytes"]+initial["postgres"]-1,
                      free=self.sample["free"]-initial["physical"]+1)
        self.assertEqual(evaluate(budget, sample, self.previous)[0], [])
        restarted = self.load_operating()
        self.assertEqual(observer["operating_capacity"](restarted, sample)["postgres"], 1)
        self.assertIn("no-comparable-wal-sample", evaluate(restarted, sample, None)[0])
        sample["pg_bytes"] += 45_965_312
        sample["free"] -= 45_965_312 + 66_637_240
        holds, _ = evaluate(restarted, sample, self.previous)
        self.assertIn("postgres-ceiling", holds)
        self.assertIn("physical-reserve", holds)
        self.assertGreater(sample["pg_bytes"], 0)
        self.assertLess(sample["pg_bytes"] + 350_000_000*len(FAMILIES),320_000_000_000)
        self.assertGreater(sample["free"],100_000_000_000)

    def test_shared_headroom_counts_competing_commitments_once(self):
        budget = self.load_operating()
        gb = 10**9
        budget["families"]["graph_edges"]["advisory_bytes"] = 5_250_000_000
        # The 16.83 GB central case would stop discovery under the old graph fence.
        sample = dict(self.sample, pg_bytes=42*gb, meili_bytes=7*gb)
        sample["tables"]["follower_edges"] = 16_480_000_000
        holds, warnings = evaluate(budget, sample, self.previous)
        self.assertEqual(holds, [])
        self.assertIn("graph_edges", warnings)
        capacity = observer["operating_capacity"]
        work = 350_000_000 * len(FAMILIES) + (128 << 20)
        headroom = capacity(budget, sample)
        self.assertEqual(headroom, dict(postgres=278*gb-work, search=2_970_000_000,
            durable=281*gb-work-30_000_000, physical=455*gb-work-30_000_000-(1536 << 20)))
        for key, field in (("postgres","pg_bytes"), ("search","meili_bytes")):
            full = dict(sample)
            full[field] += headroom[key]
            self.assertIn(key+"-ceiling", evaluate(budget, full, self.previous)[0])
            full[field] -= 1
            self.assertNotIn(key+"-ceiling", evaluate(budget, full, self.previous)[0])
        for change in (dict(physical_reserve_bytes=99*gb), dict(durable_ceiling_bytes=331*gb)):
            with self.assertRaises(ValueError):
                self.load_operating(dict(self.operating_policy(), **change))

    def test_operating_policy_refuses_legacy_fallback_and_malformed_commitments(self):
        with self.assertRaises((KeyError, ValueError)):
            self.load_operating(enabled=False)
        for field, value in (("physical_reserve_bytes", 0), ("durable_ceiling_bytes", 1),
                             ("transition_durable_ceiling_bytes", 55_000_000_000)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.load_operating(dict(self.operating_policy(), **{field: value}))
        policy = self.operating_policy()
        policy["families"]["canonical"]["ceiling_bytes"] = 1_000_000_000
        with self.assertRaisesRegex(ValueError, "advisories only"):
            self.load_operating(policy)

    def transition(self):
        self.budget["queue_budgets"] = REVIEWED_QUEUES
        keys = ("families", "meili_growth_ceiling_bytes", "meili_drain_bytes",
                "other_reserved_bytes", "queue_budgets")
        transition = {key: self.budget[key] for key in ("epoch", "mount_id", "postgres_system_id",
                       "meili_path", "meili_baseline_bytes")}
        return dict(transition, version=1, legacy=deepcopy({key: self.budget[key] for key in keys}),
                    families={name: 2_000_000_000 for name in FAMILIES},
                    meili_growth_ceiling_bytes=3_000_000_000, durable_ceiling_bytes=55_000_000_000,
                    review_at="2026-12-24T00:00:00+00:00", decision="reviewed test")

    def test_transition_rejects_relaxed_commitments_caps_and_changed_identity(self):
        candidate = self.transition()
        apply = observer["apply_transition"]
        for key, value in (("version", True), ("epoch", "another"), ("meili_baseline_bytes", 1),
                           ("meili_growth_ceiling_bytes", 3_000_000_001),
                           ("durable_ceiling_bytes", 55_000_000_001), ("decision", "")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                apply(self.budget, dict(candidate, **{key: value}))
        candidate["families"]["graph_edges"] = 7_000_000_001
        with self.assertRaises(ValueError):
            apply(self.budget, candidate)
        candidate = self.transition()
        candidate["legacy"]["families"]["graph_edges"]["outstanding_and_peak_bytes"] = 1
        with self.assertRaises(ValueError):
            apply(self.budget, candidate)

    def test_transition_retains_guards_and_accounts_for_all_commitments(self):
        budget = observer["apply_transition"](self.budget, self.transition())
        at = datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc)
        sample = dict(self.sample, observed_at=at, free=110_279_999_999,
                      pg_bytes=55_000_000_000 - self.sample["meili_bytes"] - 5_280_000_000)
        holds, warnings = evaluate(budget, sample, self.previous)
        self.assertIn("physical-reserve", holds)
        self.assertIn("transition-durable-ceiling", holds)
        self.assertIn("transition-review-due", warnings)
        self.assertIn("transition-durable", warnings)
        good = dict(self.sample, observed_at=at, retained_wal=8_000_000_000)
        self.assertIn("retained-wal-or-temp", evaluate(budget, good, self.previous)[0])
        good["retained_wal"] = 0
        self.assertEqual(evaluate(budget, good, self.previous)[0], [])
        good["meili_bytes"] = budget["meili_baseline_bytes"] + 2_970_000_000
        self.assertIn("meili-incremental-allocation", evaluate(budget, good, self.previous)[0])

    def test_transition_alerts_before_lower_percentage_boundary(self):
        budget = observer["apply_transition"](self.budget, self.transition())
        sample = dict(self.sample, observed_at=datetime(2026, 12, 20, tzinfo=timezone.utc),
                      meili_bytes=9_000_000_000, monotonic=1800)
        trend = dict(self.sample, meili_bytes=8_950_000_000, monotonic=0)
        recent = dict(sample, monotonic=1796, wal_position=40_000_000)
        holds, warnings = evaluate(budget, sample, recent, trend)
        self.assertFalse(holds)
        self.assertIn("meili-incremental", warnings)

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
        self.assertFalse(recovery.observe([], True))
        self.assertFalse(recovery.observe([], True))
        self.assertTrue(recovery.observe([], True))
        self.assertFalse(recovery.observe(["outstanding-derivation"], False))
        self.assertFalse(recovery.observe([], False))
        self.assertTrue(recovery.observe([], True))
        self.assertTrue(recovery.observe([], False))
        self.assertFalse(recovery.observe(["outstanding-derivation"], False))

    def test_queue_between_watermarks_keeps_existing_recovery(self):
        recovery = AdmissionRecovery()
        self.assertFalse(recovery.observe(["outstanding-derivation"], False))
        self.assertFalse(recovery.observe([], False))
        self.assertFalse(recovery.observe([], False))
        self.assertTrue(recovery.observe([], False))

    def test_unavailable_or_unsafe_resources_require_fresh_confirmation(self):
        for unsafe in ("measurement-unavailable", "generated-wal", "qualification-fence"):
            with self.subTest(unsafe=unsafe):
                recovery = AdmissionRecovery()
                for _ in range(3):
                    recovery.observe([], True)
                self.assertFalse(recovery.observe(["outstanding-derivation"], False))
                self.assertFalse(recovery.observe([unsafe, "outstanding-derivation"], False))
                self.assertFalse(recovery.observe([], True))
                self.assertFalse(recovery.observe([], True))
                self.assertTrue(recovery.observe([], True))

    def test_workload_budget_fences_foreground_and_profile_independently(self):
        state = WorkloadQueues(REVIEWED_QUEUES)
        counts = dict(derivation=1, search=1, author_analytics=1, profile_statistics=32)
        ages = dict(derivation=1, search=4, author_analytics=50, profile_statistics=160)
        sample = dict(outstanding_queues=counts, oldest_queue_seconds=ages)
        budget = dict(self.budget, queue_budgets=REVIEWED_QUEUES)
        validate_budget(budget)
        self.assertEqual(evaluate(budget, dict(self.sample, pending=35), self.previous), ([], []))
        self.assertEqual(state.observe(sample), ([], False))
        counts.update(derivation=9, profile_statistics=100)
        self.assertEqual(state.observe(sample), (["queue-foreground-depth", "queue-profile-statistics-depth"], False))
        counts.update(derivation=1, profile_statistics=21)
        self.assertEqual(state.observe(sample), (["queue-profile-statistics-drain"], False))
        counts["profile_statistics"] = 20
        self.assertEqual(state.observe(sample), ([], True))

    def test_worker_stall_holds_at_low_depth_until_old_work_drains(self):
        state = WorkloadQueues(REVIEWED_QUEUES)
        queues = dict(derivation=0, search=0, author_analytics=0, profile_statistics=1)
        ages = dict(derivation=0, search=0, author_analytics=0, profile_statistics=240)
        sample = dict(outstanding_queues=queues, oldest_queue_seconds=ages)
        self.assertEqual(state.observe(sample), (["queue-profile-statistics-age"], True))
        ages["profile_statistics"] = 0
        queues["profile_statistics"] = 0
        self.assertEqual(state.observe(sample), ([], True))
        del ages["search"]
        with self.assertRaises(KeyError):
            state.observe(sample)

    def test_author_admission_discounts_only_verified_cooldown(self):
        limits = deepcopy(REVIEWED_QUEUES)
        limit = limits["author-analytics"]
        limit.update(high=20, low=10, cooldown_aware_admission=True)
        with self.assertRaisesRegex(ValueError, "ordinary author queue"):
            validate_budget(dict(self.budget, queue_budgets=limits))
        observer["validate_queues"](limits, allow_cooldown=True)
        state = WorkloadQueues(limits)
        counts = dict(derivation=0, search=0, author_analytics=20, profile_statistics=0)
        ages = dict(derivation=0, search=0, author_analytics=185, profile_statistics=0)
        resume = dict(author_analytics=2)
        sample = dict(outstanding_queues=counts, oldest_queue_seconds=ages, resume_depths=resume)
        counts["author_analytics"] = 24
        self.assertEqual(state.observe(sample), ([], True))
        resume["author_analytics"] = 20
        self.assertEqual(state.observe(sample), (["queue-author-analytics-depth"], False))
        resume["author_analytics"] = 12
        self.assertEqual(state.observe(sample), (["queue-author-analytics-drain"], False))
        resume["author_analytics"] = 3
        self.assertEqual(state.observe(sample), ([], True))
        counts["derivation"] = limits["foreground"]["high"]
        self.assertEqual(state.observe(sample)[0], ["queue-foreground-depth"])
        counts["derivation"] = 0
        counts["author_analytics"] = 40
        self.assertEqual(state.observe(sample)[0], ["queue-author-analytics-backlog"])
        counts["author_analytics"] = 24
        ages["author_analytics"] = limit["max_age_seconds"]
        self.assertEqual(state.observe(sample)[0], ["queue-author-analytics-age"])
        resume["author_analytics"] = 25
        with self.assertRaises(ValueError):
            state.observe(sample)
        query = observer["queue_query"](dict(self.budget, queue_budgets=limits))
        self.assertIn("FROM pending_author_analytics_recomputes ORDER BY marked_at,pubkey LIMIT 40", query)
        self.assertIn("q.claimed_at >= now()-interval '5 minutes' OR fresh.present IS DISTINCT FROM true", query)
        limit["cooldown_aware_resume"] = True
        with self.assertRaises(ValueError):
            observer["validate_queues"](limits, allow_cooldown=True)
        del limit["cooldown_aware_admission"]
        observer["validate_queues"](limits, allow_cooldown=True)
        sample["outstanding_queues"]["author_analytics"] = 20
        sample["oldest_queue_seconds"]["author_analytics"] = 30
        sample["resume_depths"]["author_analytics"] = 0
        self.assertEqual(WorkloadQueues(limits).observe(sample), (["queue-author-analytics-depth"], True))



    def test_explicit_search_budget_keeps_search_and_derivation_independent(self):
        limits = dict(REVIEWED_QUEUES, search=dict(low=5, high=20, max_age_seconds=20))
        budget = dict(self.budget, queue_budgets=limits)
        validate_budget(budget)
        query = observer["queue_query"](budget)
        self.assertIn("FROM jobs WHERE status IN ('pending','running') LIMIT 10", query)
        self.assertIn("FROM pending_meilisearch_syncs  LIMIT 20", query)
        self.assertEqual(query.count("FROM pending_meilisearch_syncs "), 1)

        counts = dict(derivation=1, search=10, author_analytics=0, profile_statistics=0)
        ages = dict(derivation=1, search=8, author_analytics=0, profile_statistics=0)
        sample = dict(outstanding_queues=counts, oldest_queue_seconds=ages)
        state = WorkloadQueues(limits)
        self.assertEqual(state.observe(sample), ([], False))
        counts["derivation"] = 10
        self.assertEqual(state.observe(sample), (["queue-foreground-depth"], False))
        counts.update(derivation=0, search=20)
        self.assertEqual(state.observe(sample), (["queue-search-depth"], False))
        counts["search"] = 6
        self.assertEqual(state.observe(sample), (["queue-search-drain"], False))
        counts["search"] = 5
        self.assertEqual(state.observe(sample), ([], True))
        ages["search"] = 20
        self.assertEqual(state.observe(sample), (["queue-search-age"], True))

    def test_reviewed_workload_limits_and_query_caps(self):
        budget = dict(self.budget, queue_budgets=deepcopy(REVIEWED_QUEUES))
        query = observer["queue_query"](budget)
        self.assertIn("FROM pending_profile_stats_recomputes  LIMIT 100", query)
        self.assertIn("FROM pending_meilisearch_syncs  LIMIT 10", query)
        budget["queue_budgets"]["profile-statistics"]["low"] = 100
        with self.assertRaises(ValueError):
            validate_budget(budget)


if __name__ == "__main__":
    unittest.main()
