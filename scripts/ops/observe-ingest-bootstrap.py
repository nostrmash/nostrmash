#!/usr/bin/env python3
"""Publish short-lived measurements for a separately authorized ingest window."""

import argparse
from datetime import datetime, timezone
from functools import partial
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys
import tempfile
import time

CHECKS = {"cpu", "memory", "disk_io", "queue_age", "queue_depth", "api_errors", "background_idle"}
MAX_RETAINED_WAL = 8_000_000_000
MAX_TEMP = 1 << 30
MAX_WAL_RATE = 27_000_000


def pg_sample(container):
    command = [
        "docker", "exec", "--env",
        "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=1500ms -c lock_timeout=150ms",
        container, "sh", "-ec",
        'exec psql -XAtq -v ON_ERROR_STOP=1 -U "${POSTGRES_USER:-postgres}" -d "${POSTGRES_DB:-postgres}" "$@"',
        "psql", "-c",
        "SELECT (SELECT system_identifier FROM pg_control_system()), pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint,"
        " (SELECT coalesce(sum(size),0) FROM pg_ls_waldir()),"
        " (SELECT coalesce(sum(f.size),0) FROM pg_tablespace t CROSS JOIN LATERAL"
        " pg_ls_tmpdir(t.oid) f WHERE t.spcname <> 'pg_global');",
    ]
    reply = subprocess.run(command, capture_output=True, text=True, timeout=3, check=True)
    cluster, *sizes = reply.stdout.strip().split("|")
    total, retained, temp = map(int, sizes)
    if min(total, retained, temp) < 0:
        raise ValueError("invalid PostgreSQL observation")
    return time.monotonic(), total, retained, temp, cluster


def usage(previous, current, starting_wal, wal_stop, cluster):
    elapsed = current[0] - previous[0]
    generated = current[1] - previous[1]
    total = current[1] - starting_wal
    if not 0 < elapsed <= 15 or min(generated, total) < 0 or current[4] != cluster or previous[4] != cluster:
        raise ValueError("WAL observations are incomparable")
    rate = int(generated / elapsed)
    retained, temp = current[2:4]
    hold = retained >= MAX_RETAINED_WAL or temp >= MAX_TEMP or rate >= MAX_WAL_RATE or total >= wal_stop
    return dict(retained_wal_bytes=retained, visible_temp_bytes=temp, wal_bytes_per_second=rate,
                cumulative_wal_bytes=total, hold=hold)


def publish(path, reader_gid, data):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False, encoding="utf-8") as file:
        temporary = Path(file.name)
        try:
            json.dump(data, file)
            file.flush()
            if reader_gid is not None:
                os.fchown(file.fileno(), -1, reader_gid)
                os.fchmod(file.fileno(), 0o640)
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def observe(plan, digest, checks, container, output, reader_gid, observer):
    expiry = datetime.fromisoformat(plan["expires_at"])
    start = datetime.fromisoformat(plan["starts_at"])
    if not start.tzinfo or not expiry.tzinfo or not 0 < (expiry - start).total_seconds() <= 900:
        raise ValueError("invalid bootstrap window")
    if not start <= datetime.now(timezone.utc) < expiry or not plan["epoch"]:
        raise ValueError("bootstrap window is inactive")
    if not re.fullmatch(r"[a-f0-9]{32}", plan["ticket_id"]):
        raise ValueError("invalid bootstrap ticket ID")
    start_wal, budget, drain = (plan[key] for key in ("wal_baseline_bytes", "max_wal_bytes", "drain_wal_bytes"))
    cluster = plan["postgres_system_id"]
    if (any(type(n) is not int or n <= 0 for n in (start_wal, budget, drain))
            or not drain < budget <= 1_000_000_000 or not re.fullmatch(r"[0-9]{1,20}", cluster)):
        raise ValueError("expected an approved cluster, WAL baseline and separate drain budget")
    observer["validate_pressure_checks"](checks)
    if not CHECKS <= {check["name"] for check in checks["checks"]} or any(
        check["max_age_seconds"] > 45 for check in checks["checks"]
    ):
        raise ValueError("bootstrap requires fresh host, queue and concurrency controls")

    def write(state):
        publish(output, reader_gid, dict(
            state, epoch=plan["epoch"], ticket_id=plan["ticket_id"], ticket_sha256=digest,
            postgres_system_id=cluster, observed_at=datetime.now(timezone.utc).isoformat(),
        ))

    query = partial(observer["query_value"], checks["prometheus"])
    state = dict(retained_wal_bytes=0, visible_temp_bytes=0, wal_bytes_per_second=0, cumulative_wal_bytes=0)
    try:
        previous = pg_sample(container)
        while datetime.now(timezone.utc) < expiry:
            time.sleep(3)
            failed = observer["evaluate"](checks["checks"], query)
            if failed:
                print("Bootstrap resource checks held: " + ", ".join(sorted(set(failed) & CHECKS)), file=sys.stderr)
                return 1
            current = pg_sample(container)
            state = usage(previous, current, start_wal, budget - drain, cluster)
            write(state)
            if state["hold"]:
                print("Bootstrap PostgreSQL resource budget held: " + json.dumps(state, sort_keys=True), file=sys.stderr)
                return 1
            previous = current
        return 0
    finally:
        write(dict(state, hold=True))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path, help="host copy of the explicitly issued bootstrap plan")
    parser.add_argument("checks", type=Path, help="approved bounded Prometheus checks and total WAL budget")
    parser.add_argument("postgres_container")
    parser.add_argument("output", type=Path, help="observation file mapped to the ingestor")
    parser.add_argument("--reader-gid", type=int)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", args.postgres_container):
        parser.error("supply the exact PostgreSQL container identity")
    observer = runpy.run_path(str(Path(__file__).with_name("crawl-pilot-observer.py")))
    try:
        raw_plan = args.plan.read_bytes()
        if len(raw_plan) > 4096:
            raise ValueError("invalid bootstrap plan")
        plan = json.loads(raw_plan)
        checks = json.loads(args.checks.read_text(encoding="utf-8"))
        digest = hashlib.sha256(raw_plan).hexdigest()
        with args.output.with_name(args.output.name + ".lock").open("a") as lease:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return observe(plan, digest, checks, args.postgres_container, args.output, args.reader_gid, observer)
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError):
        parser.exit(1, "Bootstrap observation stopped. Verify the approved plan, monitor and PostgreSQL identity.\n")


if __name__ == "__main__":
    raise SystemExit(main())
