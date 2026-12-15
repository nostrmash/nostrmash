#!/usr/bin/env python3
"""Publish short-lived measurements for a separately authorized ingest window."""

import argparse
from datetime import datetime, timezone
from functools import partial
import json
import os
from pathlib import Path
import re
import runpy
import subprocess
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
        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint,"
        " (SELECT coalesce(sum(size),0) FROM pg_ls_waldir()),"
        " (SELECT coalesce(sum(f.size),0) FROM pg_tablespace t CROSS JOIN LATERAL"
        " pg_ls_tmpdir(t.oid) f WHERE t.spcname <> 'pg_global');",
    ]
    reply = subprocess.run(command, capture_output=True, text=True, timeout=3, check=True)
    total, retained, temp = map(int, reply.stdout.strip().split("|"))
    if min(total, retained, temp) < 0:
        raise ValueError("invalid PostgreSQL observation")
    return time.monotonic(), total, retained, temp


def usage(previous, current, starting_wal, wal_budget):
    elapsed = current[0] - previous[0]
    generated = current[1] - previous[1]
    total = current[1] - starting_wal
    if not 0 < elapsed <= 40 or min(generated, total) < 0:
        raise ValueError("WAL observations are incomparable")
    rate = int(generated / elapsed)
    retained, temp = current[2:]
    hold = retained >= MAX_RETAINED_WAL or temp >= MAX_TEMP or rate >= MAX_WAL_RATE or total >= wal_budget
    return dict(retained_wal_bytes=retained, visible_temp_bytes=temp, wal_bytes_per_second=rate, hold=hold)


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


def observe(plan, checks, container, output, reader_gid, observer):
    expiry = datetime.fromisoformat(plan["expires_at"])
    start = datetime.fromisoformat(plan["starts_at"])
    if not start.tzinfo or not expiry.tzinfo or not 0 < (expiry - start).total_seconds() <= 900:
        raise ValueError("invalid bootstrap window")
    if not start <= datetime.now(timezone.utc) < expiry or not plan["epoch"]:
        raise ValueError("bootstrap window is inactive")
    wal_budget = checks["max_total_wal_bytes"]
    if type(wal_budget) is not int or not 0 < wal_budget <= 1_000_000_000:
        raise ValueError("expected an explicit WAL budget of at most 1 GB")
    observer["validate_pressure_checks"](checks)
    if not CHECKS <= {check["name"] for check in checks["checks"]} or any(
        check["max_age_seconds"] > 45 for check in checks["checks"]
    ):
        raise ValueError("bootstrap requires fresh host, queue and concurrency controls")

    def write(state):
        publish(output, reader_gid, dict(
            state, epoch=plan["epoch"], observed_at=datetime.now(timezone.utc).isoformat(),
        ))

    query = partial(observer["query_value"], checks["prometheus"])
    try:
        previous = pg_sample(container)
        start_wal = previous[1]
        while datetime.now(timezone.utc) < expiry:
            time.sleep(3)
            if observer["evaluate"](checks["checks"], query):
                return 1
            current = pg_sample(container)
            state = usage(previous, current, start_wal, wal_budget)
            write(state)
            if state["hold"]:
                return 1
            previous = current
        return 0
    finally:
        write(dict(retained_wal_bytes=0, visible_temp_bytes=0, wal_bytes_per_second=0, hold=True))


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
        plan = json.loads(args.plan.read_text(encoding="utf-8"))
        checks = json.loads(args.checks.read_text(encoding="utf-8"))
        return observe(plan, checks, args.postgres_container, args.output, args.reader_gid, observer)
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError):
        parser.exit(1, "Bootstrap observation stopped. Verify the approved plan, monitor and PostgreSQL identity.\n")


if __name__ == "__main__":
    raise SystemExit(main())
