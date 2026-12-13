#!/usr/bin/env python3
"""Derive contact-list pilot throughput ceilings from measured inputs."""

import argparse
import json
from pathlib import Path


def calculate(measured):
    """Treat traffic and storage caps independently. All byte counts are decimal bytes."""

    def amount(name, *, zero=False, default=None):
        value = measured[name] if default is None else measured.get(name, default)
        if type(value) is not int or value < int(not zero):
            raise ValueError(f"{name} must be an integer {'>= 0' if zero else '> 0'}")
        return value

    disk_floor = max(100_000_000_000, amount("disk_recovery_reserve_bytes"))
    runway = max(7, amount("minimum_runway_days"))
    disk_holds = {
        "recovery_reserve": disk_floor,
        "other_growth_over_runway": amount("projected_other_growth_per_day_bytes", zero=True) * runway,
        "additional_retained_wal_peak": amount("additional_retained_wal_peak_bytes", zero=True),
        "additional_temporary_maintenance_peak": amount(
            "additional_temporary_maintenance_peak_bytes", zero=True, default=0
        ),
        "inflight_drain": amount("inflight_drain_bytes", zero=True),
    }
    disk_remainder = amount("available_disk_bytes") - sum(disk_holds.values())
    disk_headroom = max(0, disk_remainder)
    disk_author_budget = disk_headroom // amount("worst_permanent_bytes_per_author")
    trust_headroom = max(0, amount("safe_total_edges") - amount("current_edges", zero=True))
    trust_author_budget = trust_headroom // amount("worst_new_edges_per_author")
    total_author_budget = min(disk_author_budget, trust_author_budget)
    worst_wal = amount("worst_wal_bytes_per_author")
    worst_traffic = amount("worst_traffic_bytes_per_author")
    worst_requests = amount("worst_relay_requests_per_author")
    rates = {}
    for period in ("hour", "day"):
        wal = max(
            0,
            amount(f"safe_wal_per_{period}_bytes")
            - amount(f"background_wal_p99_per_{period}_bytes", zero=True)
            - amount(f"wal_variation_and_drain_per_{period}_bytes", zero=True),
        )
        candidates = {
            "wal": wal // worst_wal,
            "relay_bytes": amount(f"relay_bytes_per_{period}") // worst_traffic,
            "relay_requests": amount(f"relay_requests_per_{period}") // worst_requests,
            "queue_service": amount(f"safe_claims_per_{period}"),
            "cumulative_author_cap": total_author_budget,
        }
        rates[period] = {
            "max_claims": min(candidates.values()),
            "limit_by_resource": candidates,
        }
    # The daily budget cannot be enlarged by the hourly one and vice versa.
    rates["day"]["max_claims"] = min(rates["day"]["max_claims"], 24 * rates["hour"]["max_claims"])
    rates["hour"]["max_claims"] = min(rates["hour"]["max_claims"], rates["day"]["max_claims"])
    return {
        "disk_floor_bytes": disk_floor,
        "minimum_runway_days": runway,
        "disk_holds_bytes": disk_holds,
        "available_growth_bytes": disk_headroom,
        "disk_shortfall_bytes": max(0, -disk_remainder),
        "disk_author_budget": disk_author_budget,
        "trust_author_budget": trust_author_budget,
        "total_author_budget": total_author_budget,
        "rates": rates,
        "has_positive_capacity_estimate": rates["hour"]["max_claims"] > 0,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("measured_input", type=Path, help="reviewed baseline JSON file")
    args = parser.parse_args()
    try:
        estimate = calculate(json.loads(args.measured_input.read_text(encoding="utf-8")))
    except (OSError, KeyError, TypeError, ValueError) as err:
        parser.error(str(err))
    print(json.dumps(estimate, indent=2))
    return 0 if estimate["has_positive_capacity_estimate"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
