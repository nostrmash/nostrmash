"""Regression fixtures for the read-only Prometheus reference collector."""

import importlib.util
from pathlib import Path
import unittest

spec = importlib.util.spec_from_file_location(
    "compact_ranking_reference", Path(__file__).with_name("compact-ranking-reference.py")
)
reference = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reference)


def metric(name, samples, **labels):
    return {
        "metric": {
            "__name__": name,
            "job": "nostrmash-trust",
            "instance": "trust_worker:9090",
            **labels,
        },
        "values": list(samples.items()),
    }


def fixture(*, starts=None, compute_count=1, with_recount=True):
    starts = starts if starts is not None else {120: 100, 150: 100, 180: 100, 210: 100}
    phase = reference.PHASE
    result = [
        metric(reference.BUILD, dict.fromkeys(starts, 1), commit="a" * 40),
        metric(reference.PROCESS_START, starts),
        metric(phase + "_count", {150: compute_count, 180: compute_count}, phase="compute"),
        metric(phase + "_sum", {150: 12, 180: 12}, phase="compute"),
        metric(phase + "_count", {210: 1}, phase="promote"),
        metric(phase + "_sum", {210: 5}, phase="promote"),
    ]
    if with_recount:
        result.append(metric(reference.RECOUNT, {210: 1}, stage="recount_after_publication"))
    return result


class ExecutionSamplesTest(unittest.TestCase):
    def test_accepts_first_observations_in_a_continuous_process(self):
        result = reference.execution_samples(fixture())
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["complete_seconds"], 17)
        self.assertEqual(result[0]["process_started_at"], "1970-01-01T00:01:40+00:00")

    def test_pairs_within_the_same_process_after_counters_exist(self):
        rows = fixture()
        rows[2]["values"].insert(0, (120, 8))
        rows[2]["values"][1:] = [(150, 9), (180, 9)]
        rows[3]["values"] = [(120, 80), (150, 92), (180, 92)]
        rows[4]["values"] = [(180, 8), (210, 9)]
        rows[5]["values"] = [(180, 48), (210, 53)]
        rows[6]["values"] = [(180, 8), (210, 9)]
        self.assertEqual(reference.execution_samples(rows)[0]["complete_seconds"], 17)

    def test_includes_unambiguous_substage_and_process_resource_samples(self):
        rows = fixture(starts={90: 80, 120: 80, 150: 80, 180: 80, 210: 80})
        rows.extend([
            metric(reference.STAGE + "_count", {120: 1}, stage="legacy_adjacency"),
            metric(reference.STAGE + "_sum", {120: 6}, stage="legacy_adjacency"),
            metric(reference.STAGE + "_count", {150: 2}, stage="ambiguous"),
            metric(reference.STAGE + "_sum", {150: 8}, stage="ambiguous"),
            metric(reference.STAGE + "_sum", {210: 3}, stage="recount_after_publication"),
            metric(reference.RSS, {60: 600, 120: 100, 150: 210, 210: 80}),
            metric(reference.CPU, {90: 4, 210: 13}),
        ])
        sample = reference.execution_samples(rows)[0]
        self.assertEqual(sample["stage_seconds"], {"legacy_adjacency": 6, "recount_after_publication": 3})
        self.assertEqual(sample["sampled_rss_max_bytes"], 210)
        self.assertEqual(sample["sampled_process_cpu_seconds"], 9)

    def test_does_not_mix_reference_and_compact_runs_on_one_build(self):
        rows = fixture()
        compact = fixture()
        for row in compact:
            row["metric"]["instance"] = "compact_trust_worker:9090"
            if row["metric"].get("phase") == "compute" and row["metric"]["__name__"].endswith("_sum"):
                row["values"] = [(150, 2), (180, 2)]
        rows.extend(compact)
        for instance, stage in (("trust_worker:9090", "reference_rank"),
                                ("compact_trust_worker:9090", "compact_rank")):
            rows.append(metric(reference.STAGE + "_count", {150: 1}, stage=stage, instance=instance))
            rows.append(metric(reference.STAGE + "_sum", {150: 1}, stage=stage, instance=instance))
        samples = reference.execution_samples(rows)
        self.assertEqual(reference.summarize(samples), {
            "a" * 40: {
                "reference": {"count": 1, "complete_median_seconds": 17},
                "compact": {"count": 1, "complete_median_seconds": 7},
            },
        })

    def test_rejects_restarted_process_with_the_same_build(self):
        rows = fixture(starts={120: 100, 150: 100, 180: 175, 210: 175})
        self.assertEqual(reference.execution_samples(rows), [])

    def test_rejects_a_promotion_without_successful_recount_evidence(self):
        self.assertEqual(reference.execution_samples(fixture(with_recount=False)), [])

    def test_rejects_an_ambiguous_first_counter_observation(self):
        self.assertEqual(reference.execution_samples(fixture(compute_count=2)), [])

    def test_rejects_a_missing_process_observation(self):
        rows = fixture(starts={150: 100, 180: 100, 210: 100})
        self.assertEqual(reference.execution_samples(rows), [])

    def test_rejects_a_scrape_with_two_build_identifiers(self):
        rows = fixture()
        rows.append(metric(reference.BUILD, {150: 1}, commit="b" * 40))
        self.assertEqual(reference.execution_samples(rows), [])


if __name__ == "__main__":
    unittest.main()
