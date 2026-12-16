#!/usr/bin/env python3
"""Evaluate physical storage admission from the existing operator observations."""

import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

GB = 10**9
WEEK_SECONDS = 7 * 86400
STATE = ("normal", "watch", "hold", "protect", "emergency")
HEAVY_WORK = ("maintenance", "deployment", "rebuild", "backup", "search_reindex", "pilot", "bootstrap")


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


def dataset_epoch(data, now):
    epoch = data.get("epoch")
    if epoch is None:
        return None, None, False
    epoch_id = epoch["id"]
    started = datetime.fromisoformat(epoch["started_at"])
    if (not isinstance(epoch_id, str) or not epoch_id.strip()
            or started.tzinfo is None or started > now):
        raise ValueError("invalid dataset epoch")
    # Leave room for the matched, possibly 90-second-old comparison scrape.
    bootstrap = (now - started).total_seconds() < WEEK_SECONDS + 90
    return epoch_id, started, bootstrap


def samples_in_epoch(sample, epoch_id, started):
    if sample.get("epoch_id") != epoch_id:
        return False
    return all(isinstance(sample.get(key), str)
               and (at := datetime.fromisoformat(sample[key])).tzinfo is not None
               and at >= started for key in ("filesystem_at", "history_at", "growth_at",
                                               "database_at", "shared_at"))

def evaluate(data, now, previous=None):
    """Report what the policy would do. This function has no runtime consumers."""
    sample = data["sample"]
    epoch_id, epoch_started, bootstrap = dataset_epoch(data, now)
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

    if epoch_id is not None and not samples_in_epoch(sample, epoch_id, epoch_started):
        reasons.append("dataset-epoch-unverified")
    if bootstrap and operation["class"] != "bootstrap":
        reasons.append("dataset-epoch-bootstrap-only")
    if operation["class"] == "bootstrap":
        if epoch_id is None:
            reasons.append("dataset-epoch-required")
        if not 0 < candidate_peak <= GB:
            reasons.append("bootstrap-peak-outside-budget")
        if growth_per_day < GB or not drain or not whole_bytes(budget, "ordinary_incremental_peak_bytes"):
            reasons.append("bootstrap-budget-incomplete")
        for key, maximum in (("retained_wal_ceiling_bytes", 8 * GB),
                             ("visible_temp_ceiling_bytes", 2**30),
                             ("wal_rate_ceiling_bytes_per_second", 27_000_000)):
            if not 0 < whole_bytes(budget, key) <= maximum:
                reasons.append("bootstrap-telemetry-ceiling-outside-budget")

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

    if (not fresh(sample.get("history_at"), now, 300)
            or not fresh(sample.get("growth_at"), now, 300)):
        reasons.append("history-unverified")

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
    if not fresh(budget.get("reservations_at"), now, 90):
        reasons.append("reservation-inventory-stale")
    overlapping = 0
    seen = set()
    for reservation in reservations:
        overlapping += whole_bytes(reservation, "remaining_peak_bytes")
        identifier = reservation.get("id")
        if (not isinstance(identifier, str) or not identifier or identifier in seen
                or reservation.get("mount_id") != budget["mount_id"]
                or not reservation.get("owner") or not fresh(reservation.get("heartbeat_at"), now, 90)):
            reasons.append("reservation-unreconciled")
        if isinstance(identifier, str):
            seen.add(identifier)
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
                    if (previous.get("epoch_id") == epoch_id
                            and fresh(previous.get("evaluated_at"), now, 90)
                            and fresh(prior_since, datetime.fromisoformat(previous["evaluated_at"]), 24 * 3600)):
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
        "epoch_id": epoch_id,
        "bootstrap_window": bootstrap,
        "recovery_since": recovery_since,
        "operating_margin_bytes": margin,
        "operation": operation["class"],
        "evaluation_ok": True,
        "would_admit": not reasons,
        "start_permission": False,
        "reasons": list(dict.fromkeys(reasons)),
        "essential_work": ("continue within existing limits" if level < 3 else
                           "safe drain only" if level == 3 else "incident recovery only"),
        "deferrable_work": "would defer" if level >= 2 else "evaluate per operation",
        "hydration": "would defer" if level >= 2 else "existing policy",
    }



def instant(prometheus, expression, now):
    query = urlencode({"query": expression, "time": now.timestamp(), "timeout": "2500ms"})
    with urlopen(f"{prometheus.rstrip('/')}/api/v1/query?{query}", timeout=3) as response:
        payload = json.loads(response.read(65537))
    series = payload["data"]
    if (payload["status"] != "success" or payload.get("warnings")
            or series["resultType"] != "vector" or len(series["result"]) != 1):
        raise ValueError("ambiguous or unavailable Prometheus sample")
    value = float(series["result"][0]["value"][1])
    if not math.isfinite(value) or value < 0:
        raise ValueError("invalid Prometheus value")
    return value


def collect_root(data, prometheus, now, query=instant):
    """Refresh the existing root gauges and verify their identity locally."""
    collector = data["collector"]
    _, started, bootstrap = dataset_epoch(data, now)
    # This producer publishes root availability. Other mounts need their own
    # fixture and policy. Match the root device and each declared workload path.
    root = Path("/")
    device = root.stat().st_dev
    mount_id = f"{os.major(device)}:{os.minor(device)}"
    paths = collector["workload_paths"]
    if (mount_id != data["budget"]["mount_id"]
            or set(paths) != {"postgres", "meili"}
            or any(not Path(p).is_absolute() or Path(p).stat().st_dev != device for p in paths.values())):
        raise ValueError("root and workload mount identities do not match")
    usage = os.statvfs(root)
    available = usage.f_bavail * usage.f_frsize

    gauge = "nostrmash_host_available_bytes"
    def read(expression):
        return query(prometheus, expression, now)

    live = read(gauge)
    source_at = read(f"timestamp({gauge})")
    if abs(live - available) > GB or not 0 <= now.timestamp() - source_at <= 90:
        raise ValueError("root scrape is stale or inconsistent")
    growth = whole_bytes(data["budget"], "growth_bytes_per_day")
    if bootstrap:
        if source_at < started.timestamp():
            raise ValueError("root scrape predates dataset epoch")
        elapsed = int((now - started).total_seconds())
        if elapsed < 1:
            raise ValueError("dataset epoch has no elapsed observation window")
        window = f"{elapsed}s"
        required_samples = max(1, math.ceil((elapsed // 30) * 0.95))
        if read(f"count_over_time({gauge}[{window}])") < required_samples:
            raise ValueError("root epoch history is incomplete")
    else:
        window = "7d"
        prior = read(f"{gauge} offset 7d")
        prior_at = read(f"timestamp({gauge} offset 7d)")
        # The existing exporter scrapes every 30 seconds. Require 95% sample
        # coverage on both horizons and a matched endpoint at either end.
        if (not 0 <= now.timestamp() - WEEK_SECONDS - prior_at <= 90
                or (started is not None and prior_at < started.timestamp())
                or read(f"count_over_time({gauge}[24h])") < 2736
                or read(f"count_over_time({gauge}[7d])") < 19152):
            raise ValueError("root history is stale, incomplete or outside the epoch")
        growth = max(growth, math.ceil((prior - live) / 7))

    data["sample"].update(
        mount_id=mount_id,
        filesystem_at=now.isoformat(),
        available_bytes=available,
        recent_comparable_low_bytes=int(read(f"min_over_time({gauge}[{window}])")),
        history_at=now.isoformat(),
        growth_at=now.isoformat(),
    )
    data["budget"]["growth_bytes_per_day"] = growth


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("observation", type=Path)
    parser.add_argument("--previous", type=Path, help="previous shadow evaluation for hysteresis")
    parser.add_argument("--collect-root", metavar="PROMETHEUS_URL",
                        help="refresh root free bytes, weekly low and weekly growth")
    args = parser.parse_args()
    previous = None
    try:
        data = json.loads(args.observation.read_text(encoding="utf-8"))
        previous = json.loads(args.previous.read_text(encoding="utf-8")) if args.previous else None
        now = datetime.now(timezone.utc)
        if args.collect_root:
            collect_root(data, args.collect_root, now)
        decision = evaluate(data, now, previous)
    except (OSError, KeyError, IndexError, TypeError, ValueError, AttributeError):
        previous_state = previous.get("state") if isinstance(previous, dict) else None
        state = previous_state if previous_state in ("protect", "emergency") else "hold"
        print(json.dumps({"mode": "shadow", "state": state, "evaluation_ok": False,
                          "would_admit": False, "start_permission": False,
                          "reasons": ["invalid-or-unavailable-observation"]}))
        return 2
    print(json.dumps(decision, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
