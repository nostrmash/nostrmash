#!/usr/bin/env python3
"""Read single-run compute and successful recount/promote deltas from Prometheus."""

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
from statistics import median
import time
from urllib.parse import urlencode
from urllib.request import urlopen


STEP = 30
MAX_PROMOTE_DELAY = 1200
PHASE = "nostrmash_trust_phase_duration_seconds"
RECOUNT = "nostrmash_trust_compute_stage_duration_seconds_count"
BUILD = "nostrmash_build_info"
SELECTOR = (
    '{binary_role="trust_worker",'
    f'__name__=~"{PHASE}_(count|sum)|{RECOUNT}|{BUILD}",'
    'phase=~"compute|promote|^$",stage=~"recount_after_publication|^$",'
    'outcome=~"success|^$"}'
)


def execution_samples(series):
    targets = defaultdict(dict)
    for row in series:
        values = {int(stamp): float(value) for stamp, value in row["values"]}
        labels = row["metric"]
        target = labels["job"], labels["instance"]
        key = labels["__name__"], labels.get("phase", ""), labels.get("commit", "")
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

        def completed(phase):
            counts = metrics.get((PHASE + "_count", phase, ""), {})
            seconds = metrics.get((PHASE + "_sum", phase, ""), {})
            for stamp, count in sorted(counts.items()):
                before = stamp - STEP
                if len(builds[stamp]) != 1 or builds[stamp] != builds[before]:
                    continue
                if before not in counts or count - counts[before] != 1:
                    continue
                if stamp not in seconds or before not in seconds or seconds[stamp] <= seconds[before]:
                    continue
                yield stamp, seconds[stamp] - seconds[before], next(iter(builds[stamp]))

        recount = metrics.get((RECOUNT, "", ""), {})
        compute = list(completed("compute"))
        previous_promotion = 0
        for stamp, promote_seconds, commit in completed("promote"):
            eligible = [
                (start, seconds) for start, seconds, build in compute
                if previous_promotion < start <= stamp and stamp - start < MAX_PROMOTE_DELAY and build == commit
            ]
            previous_promotion = stamp
            if len(eligible) != 1 or stamp - STEP not in recount or stamp not in recount:
                continue
            if recount[stamp] - recount[stamp - STEP] != 1:
                continue
            _, compute_seconds = eligible[0]
            samples.append({
                "completed_at": datetime.fromtimestamp(stamp, timezone.utc).isoformat(),
                "target": target,
                "commit": commit,
                "compute_seconds": round(compute_seconds, 3),
                "promote_through_recount_seconds": round(promote_seconds, 3),
                "complete_seconds": round(compute_seconds + promote_seconds, 3),
            })
    return sorted(samples, key=lambda row: row["completed_at"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:9090")
    parser.add_argument("--hours", type=int, choices=range(1, 25), default=18)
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
    grouped = defaultdict(list)
    for sample in samples:
        grouped[sample["commit"]].append(sample["complete_seconds"])
    print(json.dumps({
        "samples": samples,
        "by_commit": {
            commit: {"count": len(values), "complete_median_seconds": median(values)}
            for commit, values in grouped.items()
        },
    }, indent=2))


if __name__ == "__main__":
    main()
