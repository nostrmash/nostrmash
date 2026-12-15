#!/usr/bin/env python3
"""Evaluate physical storage admission from the existing operator observations."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path

GB = 10**9
STATE = ("normal", "watch", "hold", "protect", "emergency")
HEAVY_WORK = ("maintenance", "deployment", "rebuild", "backup", "search_reindex", "pilot")


def whole_bytes(record, key):
    value = record[key]
    if type(value) is not int or value < 0:
        raise ValueError(f"{key} must be a nonnegative integer")
    return value


def fresh(at, now, max_age):
    if not isinstance(at, str):
        return False
    observed = datetime.fromisoformat(at)
    return observed.tzinfo is not None and 0 <= (now - observed).total_seconds() <= max_age


def evaluate(data, now, previous=None):
    """Report what the policy would do. This function has no runtime consumers."""
    sample = data["sample"]
    budget = data["budget"]
    reserve = max(100 * GB, whole_bytes(budget, "recovery_reserve_bytes"))
    operation = data["operation"]
    if operation["class"] not in HEAVY_WORK:
        raise ValueError("unrecognized heavy operation class")

    reasons = []
    margin = None
    reference = None
    level = 0
    candidate_peak = whole_bytes(operation, "additional_peak_bytes")
    drain = whole_bytes(budget, "drain_bytes")
    growth_per_day = whole_bytes(budget, "growth_bytes_per_day")
    horizon = max(7, whole_bytes(budget, "horizon_days"))
    clearance = max(5 * GB, whole_bytes(budget, "recovery_clearance_bytes"))
    reservations = budget["reservations"]
    if not isinstance(reservations, list):
        raise ValueError("reservations must be an array")

    if (not fresh(sample.get("filesystem_at"), now, 90)
            or not budget.get("mount_id") or sample.get("mount_id") != budget["mount_id"]):
        reasons.append("filesystem-unverified")
    else:
        available = whole_bytes(sample, "available_bytes")
        reference = min(available, whole_bytes(sample, "recent_comparable_low_bytes"))
        if available <= 50 * GB or available - drain <= 50 * GB:
            level = 4
        elif available <= reserve or available - drain <= reserve:
            level = 3

    if not fresh(sample.get("database_at"), now, 300):
        reasons.append("database-telemetry-stale")
        db_level = None
    else:
        db_level = whole_bytes(sample, "database_level")
        if db_level > 4:
            raise ValueError("invalid database pressure level")
        whole_bytes(sample, "database_bytes")
        level = max(level, (0, 1, 2, 2, 3)[db_level])
        if whole_bytes(sample, "retained_wal_bytes") >= whole_bytes(budget, "retained_wal_ceiling_bytes"):
            reasons.append("retained-wal-ceiling")
        if whole_bytes(sample, "visible_temp_bytes") >= whole_bytes(budget, "visible_temp_ceiling_bytes"):
            reasons.append("visible-temp-ceiling")
        if whole_bytes(sample, "generated_wal_bytes_per_second") >= whole_bytes(budget, "wal_rate_ceiling_bytes_per_second"):
            reasons.append("generated-wal-ceiling")

    if not fresh(sample.get("shared_at"), now, 300):
        reasons.append("shared-volume-telemetry-stale")
    else:
        whole_bytes(sample, "meili_bytes")
        whole_bytes(sample, "other_shared_bytes")

    if not fresh(budget.get("reviewed_at"), now, 3600):
        reasons.append("budget-stale")
    overlapping = 0
    for reservation in reservations:
        overlapping += whole_bytes(reservation, "remaining_peak_bytes")
        if not reservation.get("owner") or not fresh(reservation.get("heartbeat_at"), now, 90):
            reasons.append("reservation-unreconciled")
    if len(reservations) > 1:
        reasons.append("overlapping-heavy-operations")

    if reference is not None:
        pending = whole_bytes(budget, "ordinary_incremental_peak_bytes") + overlapping + drain
        remaining = reference - reserve - pending
        margin = remaining - growth_per_day * horizon
        if available - pending <= 50 * GB:
            level = 4
        elif available - pending <= reserve:
            level = max(level, 3)
        if margin <= 0:
            level = max(level, 2)
        elif remaining <= growth_per_day * (2 * horizon):
            level = max(level, 1)

    if reasons:
        level = max(level, 2)

    recovery_since = None
    if previous:
        if previous.get("mount_id") != budget["mount_id"]:
            reasons.append("previous-mount-mismatch")
            level = max(level, 2)
        else:
            prior_level = STATE.index(previous["state"])
            if prior_level > level:
                # A gap starts the recovery timer again. Keep the prior brake.
                if (not reasons and margin is not None and margin >= clearance
                        and db_level is not None and db_level <= (0, 0, 1, 3, 4)[prior_level]):
                    recovery_since = now.isoformat()
                    prior_since = previous.get("recovery_since")
                    if fresh(previous.get("evaluated_at"), now, 90) and prior_since:
                        recovery_since = prior_since
                    elapsed = (now - datetime.fromisoformat(recovery_since)).total_seconds()
                    if elapsed >= 900 and (prior_level != 4 or budget.get("emergency_exit_approved") is True):
                        prior_level -= 1
                        recovery_since = None
                level = max(level, prior_level)

    if reservations:
        reasons.append("heavy-operation-already-reserved")
    if margin is None or margin <= candidate_peak:
        reasons.append("insufficient-operation-headroom")
    if level >= 2:
        reasons.append("pressure-hold")

    return {
        "mode": "shadow",
        "evaluated_at": now.isoformat(),
        "mount_id": budget["mount_id"],
        "state": STATE[level],
        "recovery_since": recovery_since,
        "operating_margin_bytes": margin,
        "operation": operation["class"],
        "would_admit": not reasons,
        "reasons": list(dict.fromkeys(reasons)),
        "essential_work": ("continue within existing limits" if level < 3 else
                           "safe drain only" if level == 3 else "incident recovery only"),
        "deferrable_work": "would defer" if level >= 2 else "evaluate per operation",
        "hydration": "would defer" if level >= 2 else "existing policy",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("observation", type=Path)
    parser.add_argument("--previous", type=Path, help="previous shadow evaluation for hysteresis")
    args = parser.parse_args()
    try:
        load = lambda path: json.loads(path.read_text(encoding="utf-8"))
        decision = evaluate(load(args.observation), datetime.now(timezone.utc),
                            load(args.previous) if args.previous else None)
    except (OSError, KeyError, TypeError, ValueError) as err:
        parser.error(str(err))
    print(json.dumps(decision, indent=2))


if __name__ == "__main__":
    main()
