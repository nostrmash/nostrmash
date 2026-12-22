#!/usr/bin/env python3
"""Collect a private bounded cohort and measure indexed canonical presence."""

import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
import fcntl
from itertools import islice
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile


EVENT = re.compile(r"[a-f0-9]{64}")
NATIVE = re.compile(r"/api/v1/(?:events/([a-f0-9]{64})|notes/([a-f0-9]{64})/summary)")
CONTAINER = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,90}")
RETURN_OUTCOMES = {"expired", "eligibility_unknown", "withheld_or_unproven", "eligible_local_hit", "eligible_local_miss"}
CAP = 1024
TTL = timedelta(hours=72)


def stamp(raw):
    value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if value.tzinfo is None:
        raise ValueError("a timestamp offset is required")
    return value


def receipt(row, now):
    event, author = row.get("event_id", ""), row.get("pubkey", "")
    signed, expires = row.get("created_at"), row.get("expires_at")
    if not EVENT.fullmatch(event) or not EVENT.fullmatch(author) or type(signed) is not int:
        return None
    if expires is not None and type(expires) is not int:
        return None
    seen = stamp(row["ack_at"])
    if not now - TTL <= seen <= now:
        return None
    return {"event_id": event, "pubkey": author, "created_at": signed, "expires_at": expires,
            "ack_at": seen.isoformat()}


def add_logs(cohort, stream, now):
    counts = Counter()
    for line in islice(stream, 20_001):
        counts["input_lines"] += 1
        if counts["input_lines"] > 20_000:
            raise ValueError("collect a shorter log window")
        if len(line) > 65_536:
            continue
        try:
            row = json.loads(line)
            message = row.get("msg")
            if message == "note_recovery_cohort_insert":
                candidate = receipt(row, now)
                if candidate is not None and candidate["event_id"] not in cohort:
                    if len(cohort) >= CAP:
                        counts["cohort_capacity_dropped"] += 1
                        continue
                    cohort[candidate["event_id"]] = candidate
                    counts["added_receipt"] += 1
            elif message == "note_recovery_cohort_return":
                event = cohort.get(row.get("event_id"))
                outcome = row.get("outcome")
                if event is not None and outcome in RETURN_OUTCOMES and stamp(row["time"]) >= stamp(event["ack_at"]):
                    event.setdefault("observed_return", outcome)
            elif message == "http_request" and row.get("method") == "GET":
                match = NATIVE.fullmatch(row.get("path_actual", ""))
                event = cohort.get(match[1] or match[2]) if match else None
                if event is not None and stamp(row["time"]) >= stamp(event["ack_at"]) + timedelta(minutes=1):
                    event["later_native_demand"] = True
        except (KeyError, AttributeError, TypeError, ValueError):
            continue
    return dict(counts)


def indexed_presence(cohort, container, lower, upper):
    if not CONTAINER.fullmatch(container):
        raise ValueError("invalid database container name")
    now = datetime.now(timezone.utc)
    events = [row for row in cohort.values() if lower <= now - stamp(row["ack_at"]) < upper]
    if not events:
        return {"selected": 0}
    rows = json.dumps([receipt(row, now) for row in events], separators=(",", ":"))
    # Receipt fields are limited to hex, integers and ISO timestamps. The
    # sample drives each lookup by primary key within a read-only transaction.
    statement = """
        SELECT COALESCE(json_object_agg(disposition, count), '{}'::json)
        FROM (
            SELECT disposition, count(*) FROM (
                SELECT CASE
                    WHEN sampled.expires_at <= EXTRACT(EPOCH FROM now())::bigint THEN 'expired'
                    WHEN relay_intel_deleted(sampled.pubkey, 1, '', sampled.event_id, sampled.created_at)
                      OR EXISTS (SELECT FROM account_states WHERE pubkey=sampled.pubkey AND state='blocked')
                      OR EXISTS (SELECT FROM spam_accounts WHERE pubkey=sampled.pubkey) THEN 'withheld'
                    WHEN e.id IS NOT NULL AND e.kind = 1 THEN 'present'
                    WHEN e.id IS NOT NULL THEN 'unexpected_kind'
                    ELSE 'absent_at_check' END AS disposition
                FROM jsonb_to_recordset('%s'::jsonb) AS sampled(event_id text, pubkey text, created_at bigint, expires_at bigint)
                LEFT JOIN events e ON e.id=sampled.event_id
            ) classified GROUP BY disposition
        ) counts
    """ % rows
    command = ["docker", "exec", "-e", "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=2500 -c enable_seqscan=off",
               container, "sh", "-c", 'exec psql -XAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"',
               "note-recovery-cohort", statement]
    query = subprocess.run(command, capture_output=True, text=True, timeout=6, check=True)
    return {"selected": len(events), **json.loads(query.stdout)}


def update_state(directory, collect):
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise ValueError("give a private operator-owned directory")
    with (directory / ".cohort.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = directory / "cohort.json"
        if state.exists() and (state.is_symlink() or state.stat().st_size > 512 * 1024):
            raise ValueError("unexpected cohort state")
        existing = json.loads(state.read_text()) if state.exists() else {}
        now = datetime.now(timezone.utc)
        cohort = {id: row for id, row in existing.items() if receipt(row, now) is not None}
        counts = add_logs(cohort, sys.stdin, now) if collect else {}
        if collect or len(cohort) != len(existing):
            with tempfile.NamedTemporaryFile(mode="w", dir=directory, delete=False) as out:
                json.dump(cohort, out, separators=(",", ":"))
                out.flush()
                os.fsync(out.fileno())
            os.replace(out.name, state)
        return cohort, counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--collect", action="store_true", help="consume bounded chronological JSON API logs from stdin")
    parser.add_argument("--postgres-container")
    args = parser.parse_args()
    try:
        cohort, counts = update_state(args.directory, args.collect)
        report = {"observed_at": datetime.now(timezone.utc).isoformat(), "confirmed_inserts": len(cohort),
                  "later_hex_native_requests": sum(row.get("later_native_demand", False) for row in cohort.values()),
                  "same_process_return_outcomes": Counter(row["observed_return"] for row in cohort.values() if "observed_return" in row),
                  **counts}
        if args.postgres_container:
            for label, lower, upper in [("one_minute", 1, 15), ("one_hour", 60, 120), ("one_day", 1440, 1560)]:
                report[label] = indexed_presence(cohort, args.postgres_container, timedelta(minutes=lower), timedelta(minutes=upper))
        print(json.dumps(report, sort_keys=True))
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError):
        parser.exit(1, "Cohort collection or bounded indexed read failed. Reconcile the private inputs.\n")


if __name__ == "__main__":
    main()
