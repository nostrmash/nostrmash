"""Optional graph output of the continuous observer. Never issues individual grants."""

import concurrent.futures
import json
from pathlib import Path
import re
import runpy
import subprocess
import time

HERE = Path(__file__).resolve().parent
PRESSURE = runpy.run_path(str(HERE / "crawl-pilot-observer.py"))
REPORT = runpy.run_path(str(HERE / "production-readback.py"))["report"]
MAXIMUM = dict(queue_age=10, worker_failures=.01, critical_latency=.1, api_errors=.01,
               database_pool=.8, database_wait=.2, trust_active=0,
               trust_publication_age=4500, trust_rss=4831838208)


def validate(cfg):
    PRESSURE["validate_pressure_checks"](cfg)
    if {c["name"] for c in cfg["checks"]} != MAXIMUM.keys():
        raise ValueError("incomplete graph pressure policy")
    for check in cfg["checks"]:
        if (check["max_age_seconds"] > 90 or check.get("min", -1) < 0
                or check["max"] > MAXIMUM[check["name"]]):
            raise ValueError("graph check outside reviewed bounds")
    if (type(cfg["max_tier"]) is not int or cfg["max_tier"] not in range(5)
            or not re.fullmatch("[0-9a-f]{40}", cfg["revision"])
            or not re.fullmatch("[0-9a-f]{64}", cfg["digest"])
            or type(cfg["generation"]) is not int or cfg["generation"] <= 0):
        raise ValueError("unbound graph pressure policy")


def stage(maximum, room, warnings):
    # The observer already charged outstanding work. Leave enough additional
    # room to finish an in-flight maximum mutation and the entire retirement
    # WAL queue, even if discovery is revoked at the following observation.
    durable = min(room["postgres"], room["durable"])
    if durable <= 512 << 20 or room["physical"] <= 1536 << 20 or room["search"] <= 0:
        return None
    # Use remaining usable PG space. Family thresholds remain visible in
    # the resource report and cannot disable an otherwise funded workload.
    if durable < 16_000_000_000 or room["search"] < 500_000_000 or "physical-capacity" in warnings:
        return min(maximum, 1), True
    if durable < 32_000_000_000 or room["search"] < 1_000_000_000 or "durable-capacity" in warnings:
        return min(maximum, 2), False
    return maximum, False


def external_checks(cfg, container):
    roles = REPORT(cfg["project"])
    if (len(roles) != 6 or {r["role"] for r in roles} !=
            {"edge", "meilisearch", "worker", "trust_worker", "api", "ingestor"}
            or any(row.get("health") != "healthy" or
                   (row["role"] not in ("edge", "meilisearch") and row["source"] != cfg["revision"])
                   for row in roles)):
        return None
    # Distinguish an observed error rate from a missing/stale sample.
    # Critical recovery requires explicit enablement and public readiness. The
    # admission lease, local latency and all other hard checks still apply.
    query = lambda q: PRESSURE["query_value"](cfg["prometheus"], q)
    # Source ages are sampled after the start of the 15 s authority
    # window. Require enough remaining lifetime through its last instant.
    other = [dict(c, max_age_seconds=c["max_age_seconds"] - 15)
             for c in cfg["checks"] if c["name"] != "api_errors"]
    if PRESSURE["evaluate"](other, query):
        return None
    api = next(c for c in cfg["checks"] if c["name"] == "api_errors")
    if not 0 <= query(api["age_query"]) <= api["max_age_seconds"] - 15:
        return None
    rate = query(api["query"])
    if not api["min"] <= rate <= 1:
        return None
    recovery = rate > api["max"]
    if recovery and (cfg.get("critical_recovery") is not True or rate > .02):
        return False
    # Leave renewal and drain exclusive access to background graph capacity.
    sql = """SELECT p.phase='ready' AND NOT p.invalidated AND r.status='ready'
        AND r.generation=p.generation AND p.expires_at>now()+interval '20 minutes'
        AND NOT EXISTS(SELECT FROM qualified_audience_dirty_targets OFFSET 8192 LIMIT 1)
        AND p.policy=(SELECT 'local-qualified-genuine-v1/' || active_generation::text || '/' ||
              coalesce(active_digest,'legacy') || '/' || seed_hash FROM lifecycle_policy_state
              CROSS JOIN (SELECT encode(sha256(convert_to(string_agg(pubkey,',' ORDER BY pubkey COLLATE "C"),'UTF8')),'hex') seed_hash
                 FROM (SELECT pubkey FROM trust_seeds WHERE is_active LIMIT 1025) s
                 HAVING count(*) BETWEEN 1 AND 1024 AND bool_and(pubkey COLLATE "C" ~ '^[0-9a-f]{64}$')) seeds
              WHERE singleton AND (active_generation=0 OR active_digest IS NOT NULL))
        AND NOT EXISTS(SELECT FROM pg_locks l JOIN pg_stat_activity a USING(pid)
                       WHERE l.locktype='advisory' AND l.classid=15704 AND l.objid=1 AND l.objsubid=2
                       AND l.mode='ExclusiveLock' AND l.granted AND l.database=a.datid
                       AND a.datname=current_database() AND a.application_name='nostrmash-qualification-shadow')
        FROM qualified_audience_publication p
        CROSS JOIN read_qualified_follower_count(NULL::text,true) r WHERE singleton"""
    result = subprocess.run(["docker", "exec", "--env",
        "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=1s -c lock_timeout=125ms",
        container, "sh", "-ec",
        'exec psql -XAtq -v ON_ERROR_STOP=1 -U "${POSTGRES_USER:-postgres}" -d postgres -c "$1"',
        "psql", sql], capture_output=True, text=True, timeout=3, check=True)
    value = result.stdout.strip()
    if value not in ("t", "f"):
        return None
    if value != "t":
        return False
    return "critical" if recovery else True


class GraphOutput:
    def __init__(self, path, output, budget, capacity, publish, gid):
        self.path = path
        self.policy = path.read_text()
        self.cfg = json.loads(self.policy)
        validate(self.cfg)
        self.budget, self.capacity = budget, capacity
        self.output, self.publish, self.gid = output, publish, gid
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        self.pending = self.previous = self.quiet_since = None

    def revoke(self):
        self.started = -1
        self.quiet_since = None
        self.publish(self.output, self.gid, {"allow": False})

    def observe(self, sample, warnings, *, eligible=True):
        try:
            self._observe(sample, warnings, eligible)
        except Exception:
            self.revoke()
            raise

    def _observe(self, sample, warnings, eligible):
        # At most one probe. Never wait for Docker or Prometheus in the
        # shared observer. A hold discards the prior result even after recovery.
        prior, self.previous = self.previous, sample
        if not sample or not prior or self.path.read_text() != self.policy:
            self.revoke()
            return
        now = sample["monotonic"]
        elapsed = now - prior["monotonic"]
        wal = sample["wal_position"] - prior["wal_position"]
        if (not 0 < elapsed <= 12 or not 0 <= wal < 24_000_000 * elapsed
                or sample["free"] < 120_000_000_000 or sample["retained_wal"] >= 8_000_000_000):
            self.revoke()
            return
        if self.quiet_since is None:
            self.quiet_since = now
        if not eligible:
            # Preserve measured physical history. Discard outstanding probes
            # even if they finish while the queue drains.
            self.started = -1
            self.publish(self.output, self.gid, {"allow": False})
            return
        if now - self.quiet_since < 30:
            return
        budget, cfg = self.budget, self.cfg
        limits = stage(cfg["max_tier"], self.capacity(budget, sample), warnings)
        if limits is None:
            self.revoke()
            return
        if self.pending is not None:
            if not self.pending.done():
                self.publish(self.output, self.gid, {"allow": False})
                return
            completed, self.pending = self.pending, None
            if (self.started >= self.quiet_since and 0 <= time.monotonic() - self.started < 9
                    and (mutate := completed.result()) is not None):
                recovery = mutate == "critical"
                if recovery and limits[1]:
                    self.revoke()
                    return
                self.publish(self.output, self.gid, dict(
                    epoch=budget["epoch"], mount_id=budget["mount_id"], postgres_system_id=budget["postgres_system_id"],
                    generation=cfg["generation"], digest=cfg["digest"], observed_at=self.at.isoformat(),
                    allow=True, mutate=bool(mutate), recovery=recovery,
                    retire_unspent=mutate is True and cfg.get("retire_unspent") is True,
                    max_tier=0 if recovery else limits[0] if mutate else min(limits[0], 2),
                    maintenance=limits[1] or not mutate))
            else:
                self.publish(self.output, self.gid, {"allow": False})
        self.started, self.at = now, sample["observed_at"]
        self.pending = self.pool.submit(external_checks, cfg, budget["postgres_container"])
