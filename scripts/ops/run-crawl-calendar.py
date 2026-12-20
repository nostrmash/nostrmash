#!/usr/bin/env python3
"""Spend one time-bounded slot from a privately approved crawler calendar."""

import argparse
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile


MIN_FREE = 120_000_000_000
FIRST_IMPORT = {"attempts": 2, "wal_bytes": 1_073_741_824, "custody_bytes": 0}
REFRESH = {"attempts": 1, "wal_bytes": 536_870_912, "custody_bytes": 33_554_432}
BUDGETS = {"first_import": FIRST_IMPORT, "refresh": REFRESH}


def decode(path):
    with path.open("rb") as source:
        raw = source.read(32_769)
    if len(raw) > 32_768:
        raise ValueError("calendar input exceeded its bound")
    return json.loads(raw), hashlib.sha256(raw).hexdigest()


def utc_stamp(value):
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    stamp = dt.datetime.fromisoformat(value)
    if stamp.utcoffset() != dt.timedelta(0):
        raise ValueError("a UTC timestamp is required")
    return stamp


def validate_plan(plan, runner):
    with runner.open("rb") as source:
        digest = hashlib.sha256()
        for chunk in iter(lambda: source.read(64 * 1024), b""):
            digest.update(chunk)
        runner_digest = digest.hexdigest()
    if (set(plan) != {"slots", "runner_sha256"} or
            not 1 <= len(plan["slots"]) <= 7 or
            runner_digest != plan["runner_sha256"]):
        raise ValueError("the approved calendar and exact runner are required")
    days = set()
    previous = None
    for slot in plan["slots"]:
        if set(slot) != {"starts_at", "lane"} or slot["lane"] not in BUDGETS:
            raise ValueError("an exact calendar lane is required")
        start = utc_stamp(slot["starts_at"])
        if start.date() in days or (previous and start - previous < dt.timedelta(hours=6)):
            raise ValueError("only one start per UTC day and six hours apart is permitted")
        days.add(start.date())
        previous = start
    if (max(days) - min(days)).days > 6:
        raise ValueError("the calendar expires within seven UTC days")


def persist(path, state):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as file:
        temporary = Path(file.name)
        try:
            json.dump(state, file, sort_keys=True)
            file.flush()
            os.fsync(file.fileno())
            os.replace(temporary, path)
            directory = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temporary.unlink(missing_ok=True)


def still_permitting(args, now):
    try:
        lease, _ = decode(args.lease)
        return (lease["allow"] is True and
                0 <= (now - utc_stamp(lease["observed_at"])).total_seconds() < 15 and
                shutil.disk_usage(args.filesystem).free >= MIN_FREE)
    except (OSError, KeyError, TypeError, ValueError):
        return False


def validate_receipt(receipt, request):
    if (receipt.get("slot") != request["slot"] or receipt.get("lane") != request["lane"] or
            receipt.get("settled") is not True or receipt.get("held") is not True or
            not isinstance(receipt.get("process"), str) or
            not re.fullmatch(r"[a-f0-9]{32}", receipt["process"]) or
            type(receipt.get("attempts")) is not int or
            not 0 <= receipt["attempts"] <= request["attempts"] or
            type(receipt.get("cluster_wal_bytes")) is not int or
            receipt["cluster_wal_bytes"] < 0 or
            type(receipt.get("custody_bytes")) is not int or
            not 0 <= receipt["custody_bytes"] <= request["custody_bytes"] or
            type(receipt.get("stopped")) is not bool):
        raise ValueError("the exact drained settlement receipt is required")
    return receipt


def settle(state, key, entry, receipt):
    reused = any(item.get("receipt", {}).get("process") == receipt["process"]
                 for item in state["slots"].values())
    state["slots"][key] = {**entry, "status": "settled", "receipt": receipt}
    state["disarmed"] = reused or receipt["cluster_wal_bytes"] > entry["reservation"]["wal_bytes"]


def invoke(runner, action, request, timeout):
    process = subprocess.run([runner, action], input=json.dumps(request), text=True,
                             capture_output=True, check=True, timeout=timeout)
    if len(process.stdout) > 4096:
        raise ValueError("runner receipt exceeded its bound")
    return validate_receipt(json.loads(process.stdout), request)


def tick(args, now):
    directory = args.state.parent
    metadata = directory.lstat()
    if (not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid != os.getuid() or
            metadata.st_mode & 0o077):
        raise ValueError("a private operator-owned state directory is required")
    with (directory / "calendar.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        plan, digest = decode(args.plan)
        validate_plan(plan, args.runner)
        if args.state.exists():
            state, _ = decode(args.state)
            if state["calendar"] != digest:
                raise ValueError("an existing ledger cannot be reused for a different calendar")
        else:
            state = {"calendar": digest, "disarmed": False, "slots": {}}
        for key, entry in state["slots"].items():
            if entry["status"] == "running":
                # The old process may have acquired work before interruption.
                # A restart can only read its terminal receipt.
                receipt = invoke(args.runner, "reconcile", entry["reservation"], 15)
                settle(state, key, entry, receipt)
                persist(args.state, state)
                return "interrupted_slot_reconciled"
        if state["disarmed"]:
            return "calendar_disarmed"
        for slot in plan["slots"]:
            key = slot["starts_at"]
            if key in state["slots"]:
                continue
            start = utc_stamp(key)
            if now < start:
                return "waiting"
            if now >= start + dt.timedelta(minutes=5) or not still_permitting(args, now):
                state["slots"][key] = {"status": "skipped"}
                persist(args.state, state)
                continue
            budget = BUDGETS[slot["lane"]]
            retired = [item["receipt"]["process"] for item in state["slots"].values()
                       if "receipt" in item]
            request = {"slot": key, "lane": slot["lane"], "excluded_processes": retired, **budget}
            entry = {"status": "running", "reservation": request}
            state["slots"][key] = entry
            persist(args.state, state)
            receipt = invoke(args.runner, "run", request, 300)
            settle(state, key, entry, receipt)
            persist(args.state, state)
            return "settled"
        return "calendar_complete"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("plan", "state", "runner", "lease", "filesystem"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    args = parser.parse_args()
    if not all(path.is_absolute() for path in vars(args).values()):
        parser.error("use absolute operator-controlled paths")
    os.umask(0o077)
    try:
        print(tick(args, dt.datetime.now(dt.timezone.utc)))
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as err:
        parser.exit(1, f"Calendar held ({type(err).__name__}).\n")


if __name__ == "__main__":
    main()
