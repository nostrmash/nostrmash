#!/usr/bin/env python3
"""Read aggregate useful intake and pressure over one bounded Prometheus cut."""
import argparse
from datetime import datetime, timezone
import json
from urllib.parse import urlencode
from urllib.request import urlopen


def measurements(window):
    def rate(metric):
        return f"sum(rate({metric}[{window}]))"

    def peak(metric):
        return f"max(max_over_time({metric}[{window}]))"

    assignments = "nostrmash_ingest_live_relay_slot_assignment"
    stable_slot = (f"and on(slot) (max by(slot) (changes({assignments}[{window}])) == 0) "
                   f"and on(slot) (max by(slot) ({assignments}) > 0)")
    return {
        "valid_per_second": rate('nostrmash_ingest_events_total{outcome="valid"}'),
        "outcomes_per_second": f"sum by(outcome)(rate(nostrmash_ingest_events_total[{window}]))",
        "frames_per_second": f"sum by(lane,stage)(rate(nostrmash_ingest_continuous_frames_total[{window}]))",
        "guarded_outcomes_by_lane": f"sum by(lane,outcome)(rate(nostrmash_ingest_class_outcomes_total[{window}]))",
        "accepted_by_lane_and_kind": f'sum by(lane,kind)(rate(nostrmash_ingest_class_outcomes_total{{outcome="inserted"}}[{window}]))',
        "intake_held": f"max(avg_over_time(nostrmash_ingest_continuous_held[{window}]))",
        "intake_phase_p95_seconds": f"histogram_quantile(.95,sum by(phase,le)(rate(nostrmash_ingest_continuous_phase_seconds_bucket[{window}])))",
        "api_p95_seconds": f"histogram_quantile(.95,sum by(le)(rate(nostrmash_api_request_duration_seconds_bucket[{window}])))",
        "profile_peak_depth": peak("nostrmash_pending_profile_stats_recomputes"),
        "profile_peak_age_seconds": peak("nostrmash_pending_profile_stats_oldest_age_seconds"),
        "profile_processed_per_second": rate("nostrmash_worker_profile_stats_sweeper_processed_total"),
        "author_peak_depth": peak("nostrmash_pending_author_analytics_recomputes"),
        "author_peak_age_seconds": peak("nostrmash_pending_author_analytics_oldest_age_seconds"),
        "author_processed_per_second": rate("nostrmash_worker_author_analytics_sweeper_processed_total"),
        "search_peak_depth": peak("nostrmash_pending_meilisearch_syncs"),
        "search_peak_age_seconds": peak("nostrmash_pending_meilisearch_sync_oldest_age_seconds"),
        "search_processed_per_second": rate("nostrmash_worker_meilisearch_sweeper_processed_total"),
        "jobs_peak_age_seconds": peak("nostrmash_worker_queue_backlog_oldest_pending_age_seconds"),
        "active_relay_slots": f"count({assignments} > 0)",
        "stable_slot_attempts_per_second": (
            f"sum by(slot)(rate(nostrmash_ingest_live_relay_slot_attempts_total[{window}])) {stable_slot}"
        ),
        "stable_slot_inserts_per_second": (
            f'sum by(slot)(rate(nostrmash_ingest_live_relay_slot_outcomes_total{{outcome="inserted"}}[{window}])) {stable_slot}'
        ),
        "cpu_cores": f"sum by(job)(rate(process_cpu_seconds_total[{window}]))",
        "rss_peak_bytes": f"max by(job)(max_over_time(process_resident_memory_bytes[{window}]))",
    }


def cut(url, window, at):
    report = {}
    labels = {"lane", "kind", "outcome", "stage", "phase", "slot", "job"}
    for key, expression in measurements(window).items():
        query = urlencode({"query": expression, "time": at.timestamp()})
        with urlopen(f"{url.rstrip('/')}/api/v1/query?{query}", timeout=3) as response:
            data = json.load(response)
        if data["status"] != "success" or data["data"]["resultType"] != "vector":
            raise ValueError(f"{key} did not return a Prometheus vector")
        report[key] = [
            dict(labels={k: v for k, v in row["metric"].items() if k in labels}, value=row["value"][1])
            for row in data["data"]["result"]
        ]
    return dict(observed_at=at.isoformat(), window=window, measurements=report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url")
    parser.add_argument("--window", choices=("5m", "10m", "15m", "30m", "1h"), default="10m")
    parser.add_argument("--at", type=datetime.fromisoformat)
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    if args.at is not None and (args.at.utcoffset() is None or args.at > now):
        parser.error("the cut requires a past timestamp with a time zone")
    print(json.dumps(cut(args.url, args.window, args.at or now), sort_keys=True))


if __name__ == "__main__":
    main()
