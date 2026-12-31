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
# One in-flight graph mutation across both live and graph decisions. Keep
# this working reserve through observer restart, revocation and drain.
# It is not a debit per request. WAL is separate from allocated relations.
GRAPH_WORK = 128 << 20
GRAPH_WAL = (512 + 1024) << 20
RESERVE = 100 * GB
DURABLE_CEILING = 330 * GB
MAX_MEILI_ALLOWANCE = 250_000_000
TRANSITION_FAMILY_LIMIT = 7 * GB
TRANSITION_MEILI_LIMIT = 3 * GB
TRANSITION_DURABLE_LIMIT = 55 * GB
TRANSITION_WARNING_SECONDS = 48 * 3600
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


def load_budget(budget_path, queue_policy_path=None, *, operating=False):
    budget = json.loads(budget_path.read_text())
    if queue_policy_path is not None:
        policy = json.loads(queue_policy_path.read_text())
        if not isinstance(policy, dict) or policy.keys() != QUEUE_GROUPS_WITH_SEPARATE_SEARCH.keys():
            raise ValueError("a pinned queue policy must cover each independent workload")
        if "queue_budgets" in budget and budget["queue_budgets"] != policy:
            raise ValueError("host queue budgets disagree with the pinned policy")
        budget["queue_budgets"] = policy
    if operating:
        validate_operating_budget(budget)
        budget["operating"] = True
    else:
        validate_budget(budget)
    return budget


def validate_resource_identity(budget):
    if (not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", budget["postgres_container"])
            or not re.fullmatch(r"[0-9]{1,20}", budget["postgres_system_id"])
            or not re.fullmatch(r"[0-9]+:[0-9]+", budget["mount_id"])
            or not re.fullmatch(r"[A-Za-z0-9_.-]{1,120}", budget["epoch"])
            or not Path(budget["meili_path"]).is_absolute()):
        raise ValueError("invalid resource identity")
    byte_value(budget, "other_reserved_bytes")


def validate_budget(budget):
    if "operating" in budget or "physical_reserve_bytes" in budget:
        raise ValueError("the operating policy requires explicit selection")
    validate_resource_identity(budget)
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
        validate_queues(budget["queue_budgets"])


def validate_queues(limits, *, allow_cooldown=False):
    if not isinstance(limits, dict) or limits.keys() != queue_groups(limits).keys():
        raise ValueError("the queue review must cover all workloads")
    for group, limit in limits.items():
        cooldown_flags = {"cooldown_aware_resume", "cooldown_aware_admission"} & limit.keys()
        if cooldown_flags and (not allow_cooldown or group != "author-analytics"
                               or len(cooldown_flags) != 1
                               or any(type(limit[flag]) is not bool for flag in cooldown_flags)):
            raise ValueError("choose one cooldown policy for the ordinary author queue")
        high = byte_value(limit, "high", minimum=1, maximum=MAX_QUEUE_SAMPLE_ROWS)
        byte_value(limit, "low", maximum=high - 1)
        byte_value(limit, "max_age_seconds", minimum=1)


def validate_operating_budget(budget):
    required = {"version", "epoch", "mount_id", "postgres_system_id", "postgres_container",
                "meili_path", "other_reserved_bytes", "physical_reserve_bytes",
                "durable_ceiling_bytes", "meili_drain_bytes", "families", "queue_budgets"}
    if (not isinstance(budget, dict) or budget.keys() != required
            or type(budget["version"]) is not int or budget["version"] != 1):
        raise ValueError("unknown or incomplete operating policy")
    validate_resource_identity(budget)
    byte_value(budget, "physical_reserve_bytes", minimum=RESERVE)
    ceiling = byte_value(budget, "durable_ceiling_bytes", minimum=1, maximum=DURABLE_CEILING)
    byte_value(budget, "meili_drain_bytes", minimum=1, maximum=ceiling)
    if set(budget["families"]) != FAMILIES.keys():
        raise ValueError("the operating policy must account for every storage family")
    for family in budget["families"].values():
        if not {"outstanding_and_peak_bytes"} <= family.keys() <= {"outstanding_and_peak_bytes", "advisory_bytes"}:
            raise ValueError("operating families support commitments and advisories only")
        byte_value(family, "outstanding_and_peak_bytes", maximum=ceiling)
        if "advisory_bytes" in family:
            byte_value(family, "advisory_bytes", minimum=1, maximum=ceiling)
    if operating_work(budget) >= ceiling:
        raise ValueError("outstanding work consumes the operating ceiling")
    limits = budget["queue_budgets"]
    validate_queues(limits, allow_cooldown=True)
    if limits.keys() != QUEUE_GROUPS_WITH_SEPARATE_SEARCH.keys():
        raise ValueError("the operating policy requires independent search pressure checks")


def apply_transition(budget, transition):
    """Only override approved ceilings, bound to the exact legacy policy."""
    required = {"version", "epoch", "mount_id", "postgres_system_id", "meili_path",
                "meili_baseline_bytes", "legacy", "families", "meili_growth_ceiling_bytes",
                "durable_ceiling_bytes", "review_at", "decision"}
    if not isinstance(transition, dict) or set(transition) != required or type(transition["version"]) is not int or transition["version"] != 1:
        raise ValueError("unknown or incomplete continuous transition")
    for key in ("epoch", "mount_id", "postgres_system_id", "meili_path", "meili_baseline_bytes"):
        if transition[key] != budget[key]:
            raise ValueError("transition identity mismatch")
    legacy = {key: budget[key] for key in ("families", "meili_growth_ceiling_bytes",
                                          "meili_drain_bytes", "other_reserved_bytes", "queue_budgets")}
    if transition["legacy"] != legacy or set(transition["families"]) != FAMILIES.keys():
        raise ValueError("transition does not match the reviewed legacy policy")
    if not isinstance(transition["decision"], str) or not transition["decision"].strip():
        raise ValueError("transition requires a recorded decision")
    review_at = datetime.fromisoformat(transition["review_at"])
    if review_at.utcoffset() is None:
        raise ValueError("transition review time requires a zone")
    families = {name: dict(family, ceiling_bytes=byte_value(transition["families"], name,
                                                          minimum=family["ceiling_bytes"],
                                                          maximum=TRANSITION_FAMILY_LIMIT))
                for name, family in budget["families"].items()}
    return dict(budget, families=families, meili_growth_ceiling_bytes=byte_value(
        transition, "meili_growth_ceiling_bytes", minimum=budget["meili_growth_ceiling_bytes"],
        maximum=TRANSITION_MEILI_LIMIT), transition_durable_ceiling_bytes=byte_value(
            transition, "durable_ceiling_bytes", minimum=1, maximum=TRANSITION_DURABLE_LIMIT),
                transition_review_at=review_at)


def durable_commitment(budget):
    return (budget["meili_drain_bytes"]
            + sum(family["outstanding_and_peak_bytes"] for family in budget["families"].values()))


def operating_work(budget):
    return max(WORK_BYTES, durable_commitment(budget)) + GRAPH_WORK


def operating_capacity(budget, sample):
    """Stock includes all indexes. Never add family totals to pg_database_size.

    Use the active Balanced engine boundaries. A work reservation is a
    future increment, not a second copy of already allocated disk blocks.
    WAL and rollback stock are already absent from filesystem free space.
    """
    pg = byte_value(sample, "pg_bytes", minimum=1)
    search = byte_value(sample, "meili_bytes", minimum=1)
    drain = byte_value(budget, "meili_drain_bytes", minimum=1)
    work = operating_work(budget)
    return dict(
        durable=budget["durable_ceiling_bytes"] - pg - search - work,
        postgres=320 * GB - pg - (work - drain),
        search=10 * GB - search - drain,
        physical=byte_value(sample, "free") - budget["physical_reserve_bytes"]
                 - budget["other_reserved_bytes"] - work - GRAPH_WAL,
    )


def near_limit(allocated, ceiling, previous, elapsed):
    return (allocated * 4 >= ceiling * 3
            or (previous is not None and 0 < elapsed
                and (allocated - previous) * TRANSITION_WARNING_SECONDS >= (ceiling - allocated) * elapsed))


def analytics_sample_limit(high):
    # Allow one additional batch of cooling obligations while bounding the
    # ready-work census. A saturated sample always closes admission.
    return min(MAX_QUEUE_SAMPLE_ROWS, 2 * high)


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
            cooldown_aware = limit.get("cooldown_aware_admission", False)
            sample_limit = analytics_sample_limit(limit["high"]) if cooldown_aware else limit["high"]
            depth = sum(byte_value(counts, queue, maximum=sample_limit) for queue in queues)
            age = max(ages[queue] for queue in queues)
            if not math.isfinite(age) or age < 0:
                raise ValueError("invalid queue age")
            demand = depth
            if cooldown_aware or limit.get("cooldown_aware_resume"):
                demand = byte_value(sample["resume_depths"], "author_analytics", maximum=depth)
            below_low = below_low and demand <= limit["low"]
            if age >= limit["max_age_seconds"]:
                reason = "age"
            elif cooldown_aware and depth >= sample_limit:
                reason = "backlog"
            elif (demand if cooldown_aware else depth) >= limit["high"]:
                reason = "depth"
            elif group in self.paused and demand > limit["low"]:
                reason = "drain"
            else:
                continue
            paused.add(group)
            holds.append(f"queue-{group}-{reason}")
        self.paused = paused
        return holds, below_low


def evaluate(budget, sample, previous, trend=None):
    holds = []
    warnings = []
    if sample["mount_id"] != budget["mount_id"] or sample["postgres_system_id"] != budget["postgres_system_id"]:
        return ["resource-identity"], warnings
    operating = budget.get("operating", False)
    transition_ceiling = budget.get("transition_durable_ceiling_bytes")
    commitment = durable_commitment(budget) if operating or transition_ceiling is not None else WORK_BYTES
    work = operating_work(budget) if operating else max(WORK_BYTES, commitment)
    physical_reserve = budget["physical_reserve_bytes"] if operating else RESERVE
    durable_ceiling = budget["durable_ceiling_bytes"] if operating else DURABLE_CEILING
    physical_floor = physical_reserve + budget["other_reserved_bytes"] + work + (GRAPH_WAL if operating else 0)
    durable = sample["pg_bytes"] + sample["meili_bytes"]
    if operating:
        room = operating_capacity(budget, sample)
        if room["physical"] < 0:
            holds.append("physical-reserve")
        if min(room["durable"], room["postgres"], room["search"]) <= 0:
            holds.append("durable-ceiling")
            holds.extend(k + "-ceiling" for k in ("postgres", "search") if room[k] <= 0)
    else:
        if sample["free"] < physical_floor:
            holds.append("physical-reserve")
        if durable + work >= durable_ceiling:
            holds.append("durable-ceiling")
    elapsed = sample["monotonic"] - trend["monotonic"] if trend is not None else 0
    if operating:
        prev_durable = trend["pg_bytes"] + trend["meili_bytes"] + work if trend else None
        if near_limit(durable + work, durable_ceiling, prev_durable, elapsed):
            warnings.append("durable-capacity")
        # Forecasts are advisory; the lease is governed by measured stock,
        # current work commitments and actual queue and WAL pressure.
        if trend and 0 < elapsed and physical_floor <= sample["free"] and (
            (trend["free"] - sample["free"]) * TRANSITION_WARNING_SECONDS
            >= (sample["free"] - physical_floor) * elapsed
        ):
            warnings.append("physical-capacity")
    else:
        meili_growth = max(0, sample["meili_bytes"] - budget["meili_baseline_bytes"])
        meili_committed = meili_growth + budget["meili_drain_bytes"]
        if meili_committed >= budget["meili_growth_ceiling_bytes"]:
            holds.append("meili-incremental-allocation")
    if transition_ceiling is not None:
        if durable + commitment >= transition_ceiling:
            holds.append("transition-durable-ceiling")
        prev_durable = trend["pg_bytes"] + trend["meili_bytes"] + commitment if trend else None
        prev_meili = (max(0, trend["meili_bytes"] - budget["meili_baseline_bytes"])
                      + budget["meili_drain_bytes"]) if trend else None
        if near_limit(durable + commitment, transition_ceiling, prev_durable, elapsed):
            warnings.append("transition-durable")
        if near_limit(meili_committed, budget["meili_growth_ceiling_bytes"], prev_meili, elapsed):
            warnings.append("meili-incremental")
        if sample["observed_at"] >= budget["transition_review_at"]:
            warnings.append("transition-review-due")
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
        if operating:
            if "advisory_bytes" in family and forecast >= family["advisory_bytes"]:
                warnings.append(name)
            continue
        if forecast >= min(750_000_000, family["ceiling_bytes"]):
            warnings.append(name)
        if transition_ceiling is not None:
            prev_family = (sum(byte_value(trend["tables"], table) for table in tables)
                           + family["outstanding_and_peak_bytes"]) if trend else None
            if near_limit(forecast, family["ceiling_bytes"], prev_family, elapsed):
                warnings.append(f"transition-{name}")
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
            if queue == "author_analytics" and (
                    limits[group].get("cooldown_aware_resume") or limits[group].get("cooldown_aware_admission")):
                if limits[group].get("cooldown_aware_admission"):
                    cap = analytics_sample_limit(cap)
                # Match the serving sweeper's claim lease and refresh gap.
                # Active claims still count as work. A missing fresh projection
                # never earns a cooldown discount. Hitting this separate
                # sample bound holds admission regardless of measured demand.
                entries.append(f"""'{queue}',(SELECT json_build_array(count(*),
                    GREATEST(0,extract(epoch FROM now()-min(q.marked_at))),
                    count(*) FILTER (WHERE q.claimed_at >= now()-interval '5 minutes' OR fresh.present IS DISTINCT FROM true))
                    FROM (SELECT pubkey,marked_at,claimed_at FROM {table} ORDER BY marked_at,pubkey LIMIT {cap}) q
                    LEFT JOIN LATERAL (SELECT bool_and(recent.updated_at <= now()) AS present FROM (SELECT e.updated_at FROM author_engagement_stats e
                        WHERE e.pubkey=q.pubkey AND e.updated_at >= now()-interval '3 minutes') recent) fresh ON true)""")
                continue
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
    if "queue_budgets" in budget:
        queue_samples = sample.pop("queue_samples")
        sample["outstanding_queues"] = {name: counts[0] for name, counts in queue_samples.items()}
        sample["oldest_queue_seconds"] = {name: counts[1] for name, counts in queue_samples.items()}
        if len(queue_samples["author_analytics"]) == 3:
            sample["resume_depths"] = {"author_analytics": queue_samples["author_analytics"][2]}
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
        families[name] = dict(allocated_bytes=allocated, committed_bytes=allocated + review["outstanding_and_peak_bytes"])
        if budget.get("operating"):
            if "advisory_bytes" in review:
                families[name]["advisory_bytes"] = review["advisory_bytes"]
        else:
            families[name]["ceiling_bytes"] = review["ceiling_bytes"]
    report = dict(event="continuous_admission_resources", epoch=budget["epoch"],
                observed_at=sample["observed_at"].isoformat(), free_bytes=sample["free"],
                postgres_bytes=sample["pg_bytes"], meili_bytes=sample["meili_bytes"],
                retained_wal_bytes=sample["retained_wal"], wal_position_bytes=sample["wal_position"],
                temporary_bytes=sample["temporary_bytes"], families=families)
    if budget.get("operating"):
        report.update(policy="operating-v1", headroom_bytes=operating_capacity(budget, sample),
                      physical_reserve_bytes=budget["physical_reserve_bytes"],
                      durable_ceiling_bytes=budget["durable_ceiling_bytes"],
                      durable_commitment_bytes=operating_work(budget),
                      included_graph_work_bytes=GRAPH_WORK, additional_physical_wal_bytes=GRAPH_WAL,
                      other_reserved_bytes=budget["other_reserved_bytes"],
                      outstanding_queues=sample["outstanding_queues"], oldest_queue_seconds=sample["oldest_queue_seconds"])
        if "resume_depths" in sample:
            report["resume_depths"] = sample["resume_depths"]
    else:
        report["meili_baseline_bytes"] = budget["meili_baseline_bytes"]
    return report


def run(budget, output, reader_gid, graph=None):
    previous = None
    trend = None
    recovery = AdmissionRecovery()
    maintenance_recovery = AdmissionRecovery()
    last_maintenance_status = None
    workload_queues = WorkloadQueues(budget["queue_budgets"]) if "queue_budgets" in budget else None
    last_status = None
    last_resource_report = None
    while True:
        at = datetime.now(timezone.utc)
        below_low = False
        try:
            sample = capture(budget, output.parent)
            holds, warnings = evaluate(budget, sample, previous, trend)
            if workload_queues is None:
                below_low = sample["pending"] <= QUEUE_RECOVERY_LOW_WATERMARK
            elif holds != ["resource-identity"]:
                queue_holds, below_low = workload_queues.observe(sample)
                holds.extend(queue_holds)
            previous = sample
            at = sample["observed_at"]
        except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError):
            previous = None
            trend = None
            holds, warnings = ["measurement-unavailable"], []
        allow = recovery.observe(holds, below_low)
        evidence = dict(epoch=budget["epoch"], mount_id=budget["mount_id"],
                        postgres_system_id=budget["postgres_system_id"], observed_at=at.isoformat())
        PUBLISH(output, reader_gid, dict(evidence, allow=allow))
        if budget.get("operating") and output.name == "admission.json":
            maintenance_holds = [hold for hold in holds if hold != "qualification-fence"]
            maintenance_allow = maintenance_recovery.observe(maintenance_holds, below_low)
            maintenance_status = (maintenance_allow, maintenance_holds)
            if maintenance_status != last_maintenance_status:
                print(json.dumps(dict(event="maintenance_admission", allow=maintenance_allow,
                                      holds=maintenance_holds, observed_at=at.isoformat())), flush=True)
                last_maintenance_status = maintenance_status
            PUBLISH(output.with_name("maintenance-admission.json"), None,
                    dict(evidence, allow=maintenance_allow))
        if graph is not None:
            try:
                # Queue demand revokes work immediately. It is not a WAL spike.
                physical = previous if all(is_queue_hold(h) for h in holds) else None
                graph.observe(physical, warnings, eligible=allow and below_low)
            except Exception as error:
                # A failed optional observation cannot interrupt the live lease.
                graph.quiet_since = None
                print("graph held", type(error).__name__, file=sys.stderr, flush=True)
        status = (allow, holds, warnings)
        if status != last_status:
            report = dict(allow=allow, holds=holds, warnings=warnings)
            if budget.get("operating"):
                report.update(policy="operating-v1", observed_at=at.isoformat())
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
            report = resource_report(budget, sample)
            if budget.get("operating"):
                report.update(holds=holds, warnings=warnings)
            print(json.dumps(report), flush=True)
            last_resource_report = sample["monotonic"]
            if trend is None or sample["monotonic"] - trend["monotonic"] >= 1800:
                trend = sample
        time.sleep(4)


def shadow(legacy, transition, directory):
    """Compare four bounded captures and exercise admission recovery without publishing."""
    previous = None
    queues = WorkloadQueues(transition["queue_budgets"])
    recovery = AdmissionRecovery()
    for index in range(REQUIRED_HEALTHY_OBSERVATIONS + 1):
        sample = capture(legacy, directory)
        old_holds, _ = evaluate(legacy, sample, previous)
        holds, warnings = evaluate(transition, sample, previous)
        queue_holds, below_low = queues.observe(sample)
        print(json.dumps(dict(legacy_holds=old_holds + queue_holds, transition_holds=holds + queue_holds,
                              warnings=warnings, allow=recovery.observe(holds + queue_holds, below_low))),
              flush=True)
        previous = sample
        if index < REQUIRED_HEALTHY_OBSERVATIONS:
            time.sleep(4)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("budget", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--reader-gid", type=int, required=True)
    parser.add_argument("--queue-policy", type=Path, help="versioned independent queue budgets")
    policy = parser.add_mutually_exclusive_group()
    policy.add_argument("--transition", type=Path, help="reviewed continuous-only ceiling overrides")
    policy.add_argument("--operating-policy", action="store_true", help="use a versioned ordinary operating budget")
    parser.add_argument("--shadow", action="store_true", help="compare with legacy without publishing")
    parser.add_argument("--graph-policy", type=Path)
    args = parser.parse_args()
    try:
        budget = load_budget(args.budget, args.queue_policy, operating=args.operating_policy)
        if args.transition is not None:
            transition = apply_transition(budget, json.loads(args.transition.read_text()))
            if args.shadow:
                shadow(budget, transition, args.output.parent)
                return 0
            budget = transition
        elif args.shadow:
            raise ValueError("shadow requires a transition")
        with args.output.with_name(args.output.name + ".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            graph = None
            if args.graph_policy is not None and args.output.name != "graph.json":
                try:
                    path = args.output.with_name("graph.json")
                    PUBLISH(path, args.reader_gid, {"allow": False})
                    if not args.operating_policy:
                        raise ValueError("graph observation requires an operating lease")
                    create = runpy.run_path(str(Path(__file__).with_name("graph-pressure.py")))["GraphOutput"]
                    graph = create(args.graph_policy, path, budget, operating_capacity, PUBLISH, args.reader_gid)
                except Exception as error:
                    print("graph disabled", type(error).__name__, file=sys.stderr, flush=True)
            run(budget, args.output, args.reader_gid, graph)
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(f"Continuous admission observer could not start: {type(error).__name__}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
