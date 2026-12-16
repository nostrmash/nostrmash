#!/usr/bin/env python3
"""Publish renewable admission for the epoch-managed live ingestor."""

import argparse
from datetime import datetime, timezone
import fcntl
import json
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
    if sample["pending"] >= PENDING_LIMIT:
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
        'outstanding_queues',json_build_object(
            'derivation',(SELECT count(*) FROM (SELECT id FROM jobs WHERE status IN ('pending','running') LIMIT {PENDING_LIMIT}) p),
            'search',(SELECT count(*) FROM (SELECT 1 FROM pending_meilisearch_syncs LIMIT {PENDING_LIMIT}) p),
            'author_analytics',(SELECT count(*) FROM (SELECT 1 FROM pending_author_analytics_recomputes LIMIT {PENDING_LIMIT}) p),
            'profile_statistics',(SELECT count(*) FROM (SELECT 1 FROM pending_profile_stats_recomputes LIMIT {PENDING_LIMIT}) p)),
        'qualification_held',(SELECT phase='disabled' AND invalidated FROM qualified_audience_publication WHERE singleton),
        'tables',(SELECT json_object_agg(name,pg_total_relation_size(to_regclass('public.'||name)))
           FROM unnest(ARRAY[{names}]) AS name));"""
    command = ["docker", "exec", "--env", "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=1500ms -c lock_timeout=150ms",
               budget["postgres_container"], "sh", "-ec",
               'exec psql -XAtq -v ON_ERROR_STOP=1 -U "${POSTGRES_USER:-postgres}" -d postgres -c "$1"', "psql", sql]
    at = datetime.now(timezone.utc)
    mono = time.monotonic()
    pg = subprocess.run(command, capture_output=True, text=True, timeout=3, check=True)
    blocks = subprocess.run(["ionice", "-c3", "du", "-sxB1", "--", str(meili)], capture_output=True, text=True, timeout=3, check=True)
    sample = json.loads(pg.stdout)
    sample["pending"] = sum(sample["outstanding_queues"].values())
    return dict(sample, mount_id=mount, free=fs.f_bavail * fs.f_frsize,
                meili_bytes=int(blocks.stdout.split()[0]), monotonic=mono, observed_at=at)


class AdmissionRecovery:
    def __init__(self):
        self.healthy = 0
        self.resource_healthy = 0
        self.queue_recovery = False

    def observe(self, holds, pending):
        if holds == [QUEUE_HOLD]:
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
                and pending <= QUEUE_RECOVERY_LOW_WATERMARK):
            self.healthy = REQUIRED_HEALTHY_OBSERVATIONS
        if self.healthy >= REQUIRED_HEALTHY_OBSERVATIONS:
            self.queue_recovery = False
            return True
        return False


def run(budget, output, reader_gid):
    previous = None
    recovery = AdmissionRecovery()
    last_status = None
    while True:
        at = datetime.now(timezone.utc)
        pending = None
        try:
            sample = capture(budget, output.parent)
            holds, warnings = evaluate(budget, sample, previous)
            previous = sample
            at = sample["observed_at"]
            pending = sample["pending"]
        except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError):
            previous = None
            holds, warnings = ["measurement-unavailable"], []
        allow = recovery.observe(holds, pending)
        PUBLISH(output, reader_gid, dict(epoch=budget["epoch"], mount_id=budget["mount_id"],
                postgres_system_id=budget["postgres_system_id"], observed_at=at.isoformat(), allow=allow))
        status = (allow, holds, warnings)
        if status != last_status:
            report = dict(allow=allow, holds=holds, warnings=warnings)
            if QUEUE_HOLD in holds:
                report["outstanding_queues_capped_at"] = PENDING_LIMIT
                report["outstanding_queues"] = sample["outstanding_queues"]
            print(json.dumps(report), flush=True)
            last_status = status
        time.sleep(4)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("budget", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--reader-gid", type=int, required=True)
    args = parser.parse_args()
    try:
        budget = json.loads(args.budget.read_text())
        validate_budget(budget)
        with args.output.with_name(args.output.name + ".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            run(budget, args.output, args.reader_gid)
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(f"Continuous admission observer could not start: {type(error).__name__}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
