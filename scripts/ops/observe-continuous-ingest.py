#!/usr/bin/env python3
"""Publish renewable admission for the epoch-managed live ingestor."""

import argparse
from datetime import datetime, timezone
import fcntl
import json
import math
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys
import time


GB = 1_000_000_000
WORK_BYTES = GB
RESERVE = 100 * GB
DURABLE_CEILING = 330 * GB
MAX_MEILI_ALLOWANCE = 250_000_000
WAL_LIMIT = 8 * GB
TEMP_LIMIT = 1 << 30
WAL_RATE = 27_000_000
PENDING_LIMIT = 10
QUEUE_RECOVERY_LOW_WATERMARK = PENDING_LIMIT // 2
QUEUE_HOLD = "outstanding-derivation"
REQUIRED_HEALTHY_OBSERVATIONS = 3
RESOURCE_REPORT_SECONDS = 300
MAX_QUEUE_SAMPLE_ROWS = 512
QUEUE_GROUPS = {
    "foreground": ("derivation", "search"),
    "author-analytics": ("author_analytics",),
    "profile-statistics": ("profile_statistics",),
}
QUEUE_GROUPS_WITH_SEPARATE_SEARCH = {
    **QUEUE_GROUPS,
    "foreground": ("derivation",),
    "search": ("search",),
}
QUEUE_SOURCES = {
    "derivation": ("jobs", "created_at", "WHERE status IN ('pending','running')"),
    "search": ("pending_meilisearch_syncs", "marked_at", ""),
    "author_analytics": ("pending_author_analytics_recomputes", "marked_at", ""),
    "profile_statistics": ("pending_profile_stats_recomputes", "marked_at", ""),
}
FAMILIES = {
    "canonical": ("events",),
    "claims": ("applied_stat_deltas",),
    "relay": ("event_relays",),
    "graph_edges": ("follower_edges",),
    "graph_lists": ("contact_lists_latest",),
    "graph_history": ("follower_gain_events", "follower_loss_events"),
    "expanded_tags": ("event_tags",),
    "hashtags": ("event_hashtags",),
    "urls": ("event_urls",),
    "references": ("event_references",),
    "profiles": ("profiles_latest", "account_states", "profile_public_stats"),
    "feed_and_discovery": ("author_recent_events", "author_feed_events", "note_discovery_stats",
                           "trusted_note_discovery_candidates", "trusted_profile_discovery_candidates"),
    "queues": ("jobs", "pending_meilisearch_syncs", "pending_author_analytics_recomputes", "pending_profile_stats_recomputes"),
    "historical_projections": ("author_activity_daily", "author_activity_windows", "primal_notifications"),
    "sql_search": ("search_documents",),
}
PUBLISH = runpy.run_path(str(Path(__file__).with_name("observe-ingest-bootstrap.py")))["publish"]


def byte_value(values, key, *, minimum=0, maximum=None):
    value = values[key]
    if type(value) is not int or value < minimum or (maximum is not None and value > maximum):
        raise ValueError(f"invalid byte count for {key}")
    return value


def queue_groups(limits):
    if "search" in limits:
        return QUEUE_GROUPS_WITH_SEPARATE_SEARCH
    return QUEUE_GROUPS


def load_budget(budget_path, queue_policy_path=None):
    budget = json.loads(budget_path.read_text())
    if queue_policy_path is not None:
        policy = json.loads(queue_policy_path.read_text())
        if not isinstance(policy, dict) or policy.keys() != QUEUE_GROUPS_WITH_SEPARATE_SEARCH.keys():
            raise ValueError("a pinned queue policy must cover each independent workload")
        if "queue_budgets" in budget and budget["queue_budgets"] != policy:
            raise ValueError("host queue budgets disagree with the pinned policy")
        budget["queue_budgets"] = policy
    validate_budget(budget)
    return budget


def validate_budget(budget):
    if (not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", budget["postgres_container"])
            or not re.fullmatch(r"[0-9]{1,20}", budget["postgres_system_id"])
            or not re.fullmatch(r"[0-9]+:[0-9]+", budget["mount_id"])
            or not re.fullmatch(r"[A-Za-z0-9_.-]{1,120}", budget["epoch"])
            or not Path(budget["meili_path"]).is_absolute()):
        raise ValueError("invalid resource identity")
    byte_value(budget, "other_reserved_bytes")
    byte_value(budget, "meili_baseline_bytes", minimum=1)
    byte_value(budget, "meili_growth_ceiling_bytes", minimum=1, maximum=MAX_MEILI_ALLOWANCE)
    byte_value(budget, "meili_drain_bytes", minimum=1, maximum=budget["meili_growth_ceiling_bytes"])
    if set(budget["families"]) != FAMILIES.keys():
        raise ValueError("the review must cover every storage family")
    for family in budget["families"].values():
        ceiling = byte_value(family, "ceiling_bytes", minimum=1, maximum=GB)
        byte_value(family, "outstanding_and_peak_bytes", minimum=1, maximum=ceiling)
    for key in ("graph_edges", "graph_history"):
        byte_value(budget["families"][key], "outstanding_and_peak_bytes", minimum=350_000_000)
    if "queue_budgets" in budget:
        limits = budget["queue_budgets"]
        if not isinstance(limits, dict) or limits.keys() != queue_groups(limits).keys():
            raise ValueError("the queue review must cover all workloads")
        for limit in limits.values():
            high = byte_value(limit, "high", minimum=1, maximum=MAX_QUEUE_SAMPLE_ROWS)
            byte_value(limit, "low", maximum=high - 1)
            byte_value(limit, "max_age_seconds", minimum=1)


class WorkloadQueues:
    def __init__(self, limits):
        self.limits = limits
        self.groups = queue_groups(limits)
        self.paused = set()

    def observe(self, sample):
        counts = sample["outstanding_queues"]
        ages = sample["oldest_queue_seconds"]
        paused = set()
        holds = []
        below_low = True
        for group, queues in self.groups.items():
            limit = self.limits[group]
            depth = sum(byte_value(counts, queue, maximum=limit["high"]) for queue in queues)
            age = max(ages[queue] for queue in queues)
            if not math.isfinite(age) or age < 0:
                raise ValueError("invalid queue age")
            below_low = below_low and depth <= limit["low"]
            if age >= limit["max_age_seconds"]:
                reason = "age"
            elif depth >= limit["high"]:
                reason = "depth"
            elif group in self.paused and depth > limit["low"]:
                reason = "drain"
            else:
                continue
            paused.add(group)
            holds.append(f"queue-{group}-{reason}")
        self.paused = paused
        return holds, below_low


def evaluate(budget, sample, previous):
    holds = []
    warnings = []
    if sample["mount_id"] != budget["mount_id"] or sample["postgres_system_id"] != budget["postgres_system_id"]:
        return ["resource-identity"], warnings
    if sample["free"] - budget["other_reserved_bytes"] < RESERVE + WORK_BYTES:
        holds.append("physical-reserve")
    if sample["pg_bytes"] + sample["meili_bytes"] + WORK_BYTES >= DURABLE_CEILING:
        holds.append("durable-ceiling")
    meili_growth = max(0, sample["meili_bytes"] - budget["meili_baseline_bytes"])
    if meili_growth + budget["meili_drain_bytes"] >= budget["meili_growth_ceiling_bytes"]:
        holds.append("meili-incremental-allocation")
    if sample["retained_wal"] >= WAL_LIMIT or sample["temporary_bytes"] >= TEMP_LIMIT:
        holds.append("retained-wal-or-temp")
    if previous is None or sample["postgres_system_id"] != previous["postgres_system_id"]:
        holds.append("no-comparable-wal-sample")
    else:
        seconds = sample["monotonic"] - previous["monotonic"]
        change = sample["wal_position"] - previous["wal_position"]
        if not 0 < seconds <= 12 or not 0 <= change < WAL_RATE * seconds:
            holds.append("generated-wal")
    if "queue_budgets" not in budget and sample["pending"] >= PENDING_LIMIT:
        holds.append(QUEUE_HOLD)
    if not sample["qualification_held"]:
        holds.append("qualification-fence")
    for name, tables in FAMILIES.items():
        allocated = sum(byte_value(sample["tables"], table) for table in tables)
        family = budget["families"][name]
        forecast = allocated + family["outstanding_and_peak_bytes"]
        if forecast >= min(750_000_000, family["ceiling_bytes"]):
            warnings.append(name)
        if forecast >= family["ceiling_bytes"]:
            holds.append(f"family-{name}")
    return holds, warnings


def queue_query(budget):
    limits = budget.get("queue_budgets")
    if limits is None:
        entries = [
            f"'{queue}',(SELECT count(*) FROM (SELECT 1 FROM {table} {predicate} LIMIT {PENDING_LIMIT}) q)"
            for queue, (table, _, predicate) in QUEUE_SOURCES.items()
        ]
        return "'outstanding_queues',json_build_object(" + ",".join(entries) + ")"
    entries = []
    for group, queues in queue_groups(limits).items():
        cap = byte_value(limits[group], "high", minimum=1, maximum=MAX_QUEUE_SAMPLE_ROWS)
        for queue in queues:
            table, stamp, predicate = QUEUE_SOURCES[queue]
            entries.append(
                f"'{queue}',(SELECT json_build_array(count(*), GREATEST(0, "
                f"extract(epoch FROM now()-min({stamp})))) "
                f"FROM (SELECT {stamp} FROM {table} {predicate} LIMIT {cap}) q)"
            )
    return "'queue_samples',json_build_object(" + ",".join(entries) + ")"


def identity(directory):
    dev = directory.stat().st_dev
    return f"{os.major(dev)}:{os.minor(dev)}"


def capture(budget, directory):
    mount = identity(directory)
    meili = Path(budget["meili_path"])
    if mount != budget["mount_id"] or identity(meili) != mount:
        raise ValueError("mount mismatch")
    fs = os.statvfs(directory)
    names = ",".join("'" + name + "'" for names in FAMILIES.values() for name in names)
    sql = f"""SELECT json_build_object(
        'postgres_system_id',(SELECT system_identifier::text FROM pg_control_system()),
        'pg_bytes',pg_database_size(current_database()),
        'wal_position',pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint,
        'retained_wal',(SELECT coalesce(sum(size),0) FROM pg_ls_waldir()),
        'temporary_bytes',(SELECT coalesce(sum(f.size),0) FROM pg_tablespace t
           CROSS JOIN LATERAL pg_ls_tmpdir(t.oid) f WHERE t.spcname <> 'pg_global'),
        {queue_query(budget)},
        'qualification_held',(SELECT phase='disabled' AND invalidated FROM qualified_audience_publication WHERE singleton),
        'tables',(SELECT json_object_agg(name, CASE
           WHEN name <> 'applied_stat_deltas' THEN pg_total_relation_size(to_regclass('public.'||name))
           WHEN to_regclass('public.applied_stat_delta_keys') IS NOT NULL THEN
               pg_total_relation_size(to_regclass('public.applied_stat_delta_keys')) +
               pg_total_relation_size(to_regclass('public.stat_delta_projection_codes')) +
               COALESCE(pg_total_relation_size(to_regclass('public.applied_stat_deltas_legacy')), 0) +
               CASE WHEN (SELECT relkind FROM pg_class WHERE oid=to_regclass('public.applied_stat_deltas')) = 'r'
                    THEN pg_total_relation_size(to_regclass('public.applied_stat_deltas')) ELSE 0 END
           WHEN (SELECT relkind FROM pg_class WHERE oid=to_regclass('public.applied_stat_deltas')) = 'r' THEN
               pg_total_relation_size(to_regclass('public.applied_stat_deltas')) END)
           FROM unnest(ARRAY[{names}]) AS name));"""
    command = ["docker", "exec", "--env", "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=1500ms -c lock_timeout=150ms",
               budget["postgres_container"], "sh", "-ec",
               'exec psql -XAtq -v ON_ERROR_STOP=1 -U "${POSTGRES_USER:-postgres}" -d postgres -c "$1"', "psql", sql]
    at = datetime.now(timezone.utc)
    mono = time.monotonic()
    pg = subprocess.run(command, capture_output=True, text=True, timeout=3, check=True)
    blocks = subprocess.run(["ionice", "-c3", "du", "-sxB1", "--", str(meili)], capture_output=True, text=True, timeout=3, check=True)
    sample = json.loads(pg.stdout)
    if "queue_budgets" in budget:
        queue_samples = sample.pop("queue_samples")
        sample["outstanding_queues"] = {name: counts[0] for name, counts in queue_samples.items()}
        sample["oldest_queue_seconds"] = {name: counts[1] for name, counts in queue_samples.items()}
    sample["pending"] = sum(sample["outstanding_queues"].values())
    return dict(sample, mount_id=mount, free=fs.f_bavail * fs.f_frsize,
                meili_bytes=int(blocks.stdout.split()[0]), monotonic=mono, observed_at=at)


class AdmissionRecovery:
    def __init__(self):
        self.healthy = 0
        self.resource_healthy = 0
        self.queue_recovery = False

    def observe(self, holds, below_low):
        if holds and all(is_queue_hold(reason) for reason in holds):
            self.resource_healthy += 1
            self.healthy = 0
            self.queue_recovery = True
            return False
        if holds:
            self.healthy = 0
            self.resource_healthy = 0
            self.queue_recovery = False
            return False

        self.healthy += 1
        self.resource_healthy += 1
        # A confirmed drain can reopen intake while the other safeguards
        # already have an uninterrupted run of healthy observations.
        if (self.queue_recovery
                and self.resource_healthy >= REQUIRED_HEALTHY_OBSERVATIONS
                and below_low):
            self.healthy = REQUIRED_HEALTHY_OBSERVATIONS
        if self.healthy >= REQUIRED_HEALTHY_OBSERVATIONS:
            self.queue_recovery = False
            return True
        return False


def is_queue_hold(reason):
    return reason == QUEUE_HOLD or reason.startswith("queue-")


def resource_report(budget, sample):
    families = {}
    for name, tables in FAMILIES.items():
        review = budget["families"][name]
        allocated = sum(byte_value(sample["tables"], table) for table in tables)
        families[name] = dict(allocated_bytes=allocated,
                              committed_bytes=allocated + review["outstanding_and_peak_bytes"],
                              ceiling_bytes=review["ceiling_bytes"])
    return dict(event="continuous_admission_resources", epoch=budget["epoch"],
                observed_at=sample["observed_at"].isoformat(), free_bytes=sample["free"],
                postgres_bytes=sample["pg_bytes"], meili_bytes=sample["meili_bytes"],
                meili_baseline_bytes=budget["meili_baseline_bytes"],
                retained_wal_bytes=sample["retained_wal"], wal_position_bytes=sample["wal_position"],
                temporary_bytes=sample["temporary_bytes"], families=families)


def run(budget, output, reader_gid):
    previous = None
    recovery = AdmissionRecovery()
    workload_queues = WorkloadQueues(budget["queue_budgets"]) if "queue_budgets" in budget else None
    last_status = None
    last_resource_report = None
    while True:
        at = datetime.now(timezone.utc)
        below_low = False
        try:
            sample = capture(budget, output.parent)
            holds, warnings = evaluate(budget, sample, previous)
            if workload_queues is None:
                below_low = sample["pending"] <= QUEUE_RECOVERY_LOW_WATERMARK
            elif holds != ["resource-identity"]:
                queue_holds, below_low = workload_queues.observe(sample)
                holds.extend(queue_holds)
            previous = sample
            at = sample["observed_at"]
        except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError):
            previous = None
            holds, warnings = ["measurement-unavailable"], []
        allow = recovery.observe(holds, below_low)
        PUBLISH(output, reader_gid, dict(epoch=budget["epoch"], mount_id=budget["mount_id"],
                postgres_system_id=budget["postgres_system_id"], observed_at=at.isoformat(), allow=allow))
        status = (allow, holds, warnings)
        if status != last_status:
            report = dict(allow=allow, holds=holds, warnings=warnings)
            if any(is_queue_hold(reason) for reason in holds):
                report["outstanding_queues"] = sample["outstanding_queues"]
                if workload_queues is None:
                    report["outstanding_queues_capped_at"] = PENDING_LIMIT
                else:
                    report["oldest_queue_seconds"] = sample["oldest_queue_seconds"]
            print(json.dumps(report), flush=True)
            last_status = status
        if (previous is not None and holds != ["resource-identity"]
                and (last_resource_report is None or sample["monotonic"] - last_resource_report >= RESOURCE_REPORT_SECONDS)):
            print(json.dumps(resource_report(budget, sample)), flush=True)
            last_resource_report = sample["monotonic"]
        time.sleep(4)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("budget", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--reader-gid", type=int, required=True)
    parser.add_argument("--queue-policy", type=Path, help="versioned independent queue budgets")
    args = parser.parse_args()
    try:
        budget = load_budget(args.budget, args.queue_policy)
        with args.output.with_name(args.output.name + ".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            run(budget, args.output, args.reader_gid)
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(f"Continuous admission observer could not start: {type(error).__name__}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
