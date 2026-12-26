#!/usr/bin/env python3
"""Run one guarded audience slice on a pinned Balanced host. No crawler grants."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import runpy
import subprocess
import sys
import time

HOST = Path("/opt/nostrmash-crawl")
CONFIG = Path("/var/lib/nostrmash/crawl-state/host.json")
HERE = Path(__file__).resolve().parent
LABELS = {
    "worker_failures": "dead_letter_ratio",
    "critical_latency": "critical_db_latency",
    "database_pool": "db_pool_utilization",
    "database_wait": "db_pool_waits",
    "trust_active": "trust_idle",
    "trust_rss": "trust_memory",
}
LIMITS = dict(min_free_bytes=120_000_000_000, max_retained_wal_bytes=8_500_000_000,
              max_generated_wal_bytes_per_second=32_000_000, max_generated_wal_bytes=536_870_912)


class Withheld(Exception):
    pass


def check(condition, message):
    if not condition:
        raise Withheld(message)


def verify(path, expected):
    check(hashlib.sha256(path.read_bytes()).hexdigest() == expected, "helper drift")


def configure(cfg, revision):
    check(re.fullmatch("[0-9a-f]{40}", revision) and cfg["revision"] == revision, "release drift")
    checks = [dict(c, name=LABELS.get(c["name"], c["name"])) for c in cfg["checks"]]
    return dict(cfg, local_limits=LIMITS.copy(), checks=checks)


def more_dirty(pg):
    """Continue only an unexpired, ready publication with a full repair page."""
    sql = """SELECT EXISTS (
        SELECT FROM qualified_audience_publication p
        WHERE singleton AND phase='ready' AND NOT invalidated AND expires_at>now()
          AND EXISTS (SELECT FROM qualified_audience_dirty_targets OFFSET 63 LIMIT 1)
    )"""
    cmd = ["docker", "exec", "--env",
           "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=350ms -c lock_timeout=100ms",
           pg, "sh", "-ec",
           'exec psql -XAtq -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"',
           "psql", sql]
    return subprocess.run(cmd, check=True, capture_output=True, timeout=2).stdout.strip() == b"t"


def supervised_slices(mode, run, pending, started):
    # Recheck the pressure sources before every process. No retries on a
    # failed command. The first WAL sample and lease cover the entire burst.
    for index in range(6):
        result = run()
        if result or mode != "publish" or index == 5 or time.monotonic() - started > 20:
            return result
        if not pending():
            return result


def supervise(args):
    verify(HOST / "run-crawl-host.py", "6b7eb575695e93a22d1f994d929a8ec345ff9eacf69a129cb6b056fbbf62776b")
    verify(HOST / "production-readback.py", "7ce2f89db9ad1681264e81c50df7e03281ec0ae7d1030cab040ef775c37246ab")
    verify(HERE / "qualified-audience-shadow-once.py", "7641d2dbaaa2189f3622529ec044134cafa7713002da99fe57b40ebed66f7c69")
    verify(HERE / "crawl-pilot-observer.py", "e25cdcf85d660e4dfdda81f87887d89511f7aa37ffc96d039a6c12e804b62bb5")
    host = runpy.run_path(str(HOST / "run-crawl-host.py"))
    supervisor = runpy.run_path(str(HERE / "qualified-audience-shadow-once.py"))
    observer = supervisor["load_observer"]()
    raw = CONFIG.read_bytes()
    cfg = configure(json.loads(raw), args.revision)
    host["verify_release"](cfg)
    observer.validate_pressure_checks(cfg)
    checks = cfg["checks"]
    check({c["name"] for c in checks} >= supervisor["REQUIRED_PRESSURE_CHECKS"], "missing checks")
    check(all(0 < c["max_age_seconds"] <= 90 for c in checks), "stale source policy")
    ids = host["readback"]["docker"]("ps", "-q", "--filter",
        "label=com.docker.compose.project=" + cfg["project"], "--filter",
        "label=com.docker.compose.service=trust_worker").splitlines()
    check(len(ids) == 1 and re.fullmatch("[0-9a-f]{12}", ids[0]), "ambiguous worker")
    evaluate = observer.evaluate
    sample = observer.read_host_pressure
    pg, fs = cfg["postgres"], cfg["filesystem"]
    first = sample(pg, fs)
    previous = first

    def guarded_read(container, filesystem):
        nonlocal previous
        current = sample(container, filesystem)
        failures = observer.host_failures(previous, current, LIMITS)
        check(not failures, "host pressure " + ",".join(failures))
        check(current[2] - first[2] <= LIMITS["max_generated_wal_bytes"], "slice WAL budget")
        check(CONFIG.read_bytes() == raw and host["lease_ok"](cfg), "host lease")
        previous = current
        return current

    observer.read_host_pressure = guarded_read
    time.sleep(1)
    failed = evaluate(checks, lambda q: observer.query_value(cfg["prometheus"], q))
    check(not failed, "pressure " + ",".join(failed))
    guarded_read(pg, fs)
    status = 0
    if args.mode != "check":
        command = ["docker", "exec", "-i", ids[0], "/app/trust_worker",
                   "qualification-" + args.mode + "-once"]
        status = supervised_slices(
            args.mode, lambda: supervisor["run_shadow"](observer, cfg, pg, fs, command),
            lambda: more_dirty(pg), first[0])
    last = guarded_read(pg, fs)
    print(json.dumps(dict(mode=args.mode, status=status, seconds=round(last[0]-first[0], 3),
                          free=last[1], retained=last[3], cluster_wal=last[2]-first[2])))
    return status


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("revision")
    parser.add_argument("mode", choices=["check", "shadow", "publish"])
    try:
        sys.exit(supervise(parser.parse_args()))
    except Withheld as exc:
        sys.exit("withheld: " + str(exc))
    except (ValueError, OSError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError):
        sys.exit("withheld: incomplete host readback")
