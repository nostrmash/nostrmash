#!/usr/bin/env python3
"""Read single-run compute and successful recount/promote deltas from Prometheus."""

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
from math import ceil, isfinite
from statistics import median
import time
from urllib.parse import urlencode
from urllib.request import urlopen


STEP = 30
MAX_PROMOTE_DELAY = 1200
PHASE = "nostrmash_trust_phase_duration_seconds"
STAGE = "nostrmash_trust_compute_stage_duration_seconds"
RECOUNT = STAGE + "_count"
RSS = "process_resident_memory_bytes"
CPU = "process_cpu_seconds_total"
BUILD = "nostrmash_build_info"
PROCESS_START = "process_start_time_seconds"
SELECTOR = (
    '{binary_role="trust_worker",'
    f'__name__=~"{PHASE}_(count|sum)|{STAGE}_(count|sum)|{BUILD}|{PROCESS_START}|{RSS}|{CPU}",'
    'phase=~"compute|promote|^$",'
    'outcome=~"success|^$"}'
)


def rank_mode(stages):
    reference = "reference_rank" in stages
    compact = "compact_rank" in stages
    if reference == compact:
        return "unclassified"
    return "reference" if reference else "compact"


def execution_samples(series):
    targets = defaultdict(dict)
    for row in series:
        values = {int(stamp): float(value) for stamp, value in row["values"]}
        labels = row["metric"]
        target = labels["job"], labels["instance"]
        key = labels["__name__"], labels.get("stage", labels.get("phase", "")), labels.get("commit", "")
        if key in targets[target]:
            raise ValueError(f"ambiguous metric series for {target}, {key}")
        targets[target][key] = values

    samples = []
    for target, metrics in targets.items():
        builds = defaultdict(set)
        for (name, _, commit), values in metrics.items():
            if name == BUILD and len(commit) == 40:
                for stamp, valid in values.items():
                    if valid == 1:
                        builds[stamp].add(commit)

        starts = metrics.get((PROCESS_START, "", ""), {})
        epochs = {
            stamp: (next(iter(commits)), starts[stamp])
            for stamp, commits in builds.items()
            if len(commits) == 1 and 0 < starts.get(stamp, 0) <= stamp
        }

        def completed(family, label):
            counts = metrics.get((family + "_count", label, ""), {})
            seconds = metrics.get((family + "_sum", label, ""), {})
            for stamp, count in sorted(counts.items()):
                before = stamp - STEP
                epoch = epochs.get(stamp)
                if epoch is None or epoch != epochs.get(before):
                    continue
                if count - counts.get(before, 0) != 1:
                    continue
                # The labelled histogram is created on its first observation.
                # A continuous process sample at both timestamps lets us use
                # its initial zero without crossing a build or process restart.
                previous_seconds = seconds.get(before) if before in counts else 0
                current_seconds = seconds.get(stamp)
                if previous_seconds is None or current_seconds is None:
                    continue
                duration = current_seconds - previous_seconds
                if isfinite(duration) and duration > 0:
                    yield stamp, duration, epoch

        recount = metrics.get((RECOUNT, "recount_after_publication", ""), {})
        compute = list(completed(PHASE, "compute"))
        stages = {
            name: list(completed(STAGE, name))
            for family, name, _ in metrics if family == RECOUNT
        }
        rss = metrics.get((RSS, "", ""), {})
        cpu = metrics.get((CPU, "", ""), {})
        previous_promotion = 0
        for stamp, promote_seconds, epoch in completed(PHASE, "promote"):
            lower_bound = previous_promotion
            eligible = [
                (start, seconds) for start, seconds, process in compute
                if previous_promotion < start <= stamp and stamp - start < MAX_PROMOTE_DELAY and process == epoch
            ]
            previous_promotion = stamp
            if len(eligible) != 1 or recount.get(stamp, 0) - recount.get(stamp - STEP, 0) != 1:
                continue
            compute_end, compute_seconds = eligible[0]
            commit, process_start = epoch
            # A change in the first scrape after completion can be up to one
            # step late. Keep optional observations inside that enclosing
            # window and on the same worker. They never qualify a run.
            start = max(lower_bound, compute_end - (ceil(compute_seconds / STEP) + 1) * STEP)
            stage_seconds = {}
            for name, changes in sorted(stages.items()):
                matched = [duration for when, duration, observed in changes if start < when <= stamp and observed == epoch]
                if len(matched) == 1:
                    stage_seconds[name] = round(matched[0], 3)
            rss_values = [value for when, value in rss.items()
                          if start <= when <= stamp and epochs.get(when) == epoch and isfinite(value)]
            cpu_seconds = cpu.get(stamp, float("nan")) - cpu.get(start, float("nan"))
            samples.append({
                "completed_at": datetime.fromtimestamp(stamp, timezone.utc).isoformat(),
                "target": target,
                "commit": commit,
                "process_started_at": datetime.fromtimestamp(process_start, timezone.utc).isoformat(),
                "compute_seconds": round(compute_seconds, 3),
                "promote_through_recount_seconds": round(promote_seconds, 3),
                "complete_seconds": round(compute_seconds + promote_seconds, 3),
                "stage_seconds": stage_seconds,
                "mode": rank_mode(stage_seconds),
                "sampled_rss_max_bytes": int(max(rss_values)) if rss_values else None,
                "sampled_process_cpu_seconds": round(cpu_seconds, 3) if
                    epochs.get(start) == epoch and isfinite(cpu_seconds) and cpu_seconds >= 0 else None,
            })
    return sorted(samples, key=lambda row: row["completed_at"])


def summarize(samples):
    grouped = defaultdict(lambda: defaultdict(list))
    for sample in samples:
        grouped[sample["commit"]][sample["mode"]].append(sample["complete_seconds"])
    return {
        commit: {mode: {"count": len(values), "complete_median_seconds": median(values)}
                 for mode, values in sorted(modes.items())}
        for commit, modes in sorted(grouped.items())
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:9090")
    parser.add_argument("--hours", type=int, choices=range(1, 25), default=18)
    parser.add_argument("--mode", choices=("reference", "compact"), help="include only runs with the selected ranking stage")
    args = parser.parse_args()
    end = int(time.time()) // STEP * STEP
    query = urlencode({
        "query": SELECTOR,
        "start": end - args.hours * 3600,
        "end": end,
        "step": f"{STEP}s",
        "timeout": "4s",
    })
    with urlopen(f"{args.url.rstrip('/')}/api/v1/query_range?{query}", timeout=8) as response:
        payload = json.load(response)
    if payload["status"] != "success" or payload.get("warnings"):
        raise ValueError("the bounded Prometheus query was incomplete")
    samples = execution_samples(payload["data"]["result"])
    if args.mode:
        samples = [sample for sample in samples if sample["mode"] == args.mode]
    print(json.dumps({"samples": samples, "by_commit_and_mode": summarize(samples)}, indent=2))


if __name__ == "__main__":
    main()
