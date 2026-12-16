#!/usr/bin/env python3
"""Compare existing cursor indexes under cold and simultaneous work on hosted CI."""

import os
from pathlib import Path
import re
import subprocess
import sys
import time


DATABASE = "social_graph_density_bench"
LAYOUTS = ("default_edges", "balanced_edges", "reserved_edges")
PAGE = """
SELECT p.follower_pubkey, p.source_event_id, p.contact_list_created_at
FROM graph_density.cursors c
CROSS JOIN LATERAL (
    SELECT e.follower_pubkey, e.source_event_id, e.contact_list_created_at
    FROM graph_density.{layout} e
    WHERE e.followed_pubkey = c.followed_pubkey
      AND (e.contact_list_created_at, e.source_event_id) <= (c.contact_list_created_at, c.source_event_id)
      AND (e.contact_list_created_at < c.contact_list_created_at
        OR (e.contact_list_created_at = c.contact_list_created_at AND e.source_event_id < c.source_event_id)
        OR (e.contact_list_created_at = c.contact_list_created_at AND e.source_event_id = c.source_event_id
           AND e.follower_pubkey > c.follower_pubkey))
    ORDER BY e.contact_list_created_at DESC, e.source_event_id DESC, e.follower_pubkey
    LIMIT 51
) p
WHERE c.label = {cursor};
"""
REPLACE = r"""
\set author random_zipfian(1, 2000, 1.15)
BEGIN;
SELECT pg_advisory_xact_lock(:author);
DELETE FROM graph_density.{layout} e USING graph_density.replacement_lists r
WHERE r.author = :author AND r.follower_pubkey = e.follower_pubkey;
INSERT INTO graph_density.{layout}
SELECT target, r.follower_pubkey, encode(sha256(convert_to(txid_current()::text, 'UTF8')), 'hex'),
       extract(epoch FROM transaction_timestamp())::bigint, 1, transaction_timestamp()
FROM graph_density.replacement_lists r CROSS JOIN LATERAL unnest(r.followed) targets(target)
WHERE r.author = :author;
COMMIT;
"""


def docker(container, *args, data=None):
    return subprocess.check_output(["docker", "exec", "-i", container, *args],
                                   input=data, text=True, timeout=160)


def sql(container, statement):
    return docker(container, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                  "-U", "nostrmash", "-d", DATABASE, "-c", statement).strip()


def percentiles(values):
    values = sorted(values)
    if not values:
        raise ValueError("the benchmark did not complete any transactions")
    return {f"p{q}_ms": round(values[min(len(values) - 1, (len(values) * q + 99) // 100 - 1)], 3)
            for q in (50, 95, 99)}


def restore_postgres(container):
    subprocess.run(["docker", "start", container], check=True, timeout=10, stdout=subprocess.DEVNULL)
    until = time.monotonic() + 15
    while time.monotonic() < until:
        # TCP excludes the temporary Unix-only server started by the image.
        check = subprocess.run(["docker", "exec", container, "pg_isready", "-h", "127.0.0.1",
                                "-U", "nostrmash", "-d", DATABASE], capture_output=True, timeout=4)
        if check.returncode == 0:
            return
        time.sleep(0.1)
    raise TimeoutError("disposable PostgreSQL failed to restart")


def cold_page(container, layout, label):
    subprocess.run(["docker", "stop", "-t", "5", container], check=True, timeout=15, stdout=subprocess.DEVNULL)
    try:
        subprocess.run(["sudo", "sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches"],
                       check=True, timeout=10)
    finally:
        restore_postgres(container)
    plan = sql(container, "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) " +
               PAGE.format(layout=layout, cursor=f"'{label}'"))
    time_ms = float(re.search(r"Execution Time: ([0-9.]+) ms", plan)[1])
    buffers = next((line.strip() for line in plan.splitlines() if "Buffers:" in line), "")
    print("cold", layout, label, time_ms, buffers, flush=True)
    return time_ms


def mixed_sample(container, directory, layout, trial):
    variants = [
        ("spread", PAGE.format(layout=layout, cursor="'spread'"), 3),
        ("tie", PAGE.format(layout=layout, cursor="'tie'"), 3),
        ("replace", REPLACE.format(layout=layout), 1),
    ]
    args = []
    for label, script, weight in variants:
        name = f"{directory}/{label}.sql"
        docker(container, "sh", "-ec", 'cat > "$1"', "fixture", name, data=script)
        args += ["-f", f"{name}@{weight}"]
    prefix = f"{directory}/{layout}-{trial}"
    before_wal = sql(container, "SELECT pg_current_wal_insert_lsn()")
    result = docker(container, "pgbench", "-n", "-U", "nostrmash", "-M", "prepared",
                    "-c", "8", "-j", "4", "-R", "350", "-T", "12", "-l",
                    f"--log-prefix={prefix}", *args, DATABASE)
    if not re.search(r"number of failed transactions: 0\b", result):
        raise ValueError(result)
    wal = sql(container, f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '{before_wal}')")
    records = docker(container, "sh", "-ec", 'cat "$1".*', "fixture", prefix)
    timings = [[] for _ in variants]
    for line in records.splitlines():
        _, _, duration, script_no, *rest = line.split()
        timings[int(script_no)].append(int(duration) / 1000)
    durable = sql(container, f"SELECT pg_total_relation_size('graph_density.{layout}')")
    print("mixed", layout, trial, f"wal_bytes={wal}", f"durable_bytes={durable}",
          {label: {"count": len(latency), **percentiles(latency)}
           for (label, _, _), latency in zip(variants, timings)}, flush=True)


def main():
    if os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted" or len(sys.argv) != 2 or not re.fullmatch(r"[a-f0-9]{64}", sys.argv[1]):
        raise SystemExit("use the dedicated disposable GitHub-hosted PostgreSQL service")
    container = sys.argv[1]
    setup = Path(__file__).with_suffix(".sql").read_text()
    print(docker(container, "psql", "-X", "-U", "nostrmash", "-d", DATABASE, data=setup), flush=True)
    directory = docker(container, "mktemp", "-d").strip()
    cold = {(layout, label): [] for layout in LAYOUTS for label in ("spread", "tie")}
    for trial in range(10):
        for offset in range(len(LAYOUTS)):
            layout = LAYOUTS[(trial + offset) % len(LAYOUTS)]
            label = ("spread", "tie")[trial % 2]
            cold[(layout, label)].append(cold_page(container, layout, label))
    for key, times in cold.items():
        print("cold_summary", *key, f"samples={times}", percentiles(times), flush=True)
    for trial in range(3):
        for offset in range(len(LAYOUTS)):
            mixed_sample(container, directory, LAYOUTS[(trial + offset) % len(LAYOUTS)], trial)


if __name__ == "__main__":
    main()
