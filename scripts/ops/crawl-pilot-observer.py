#!/usr/bin/env python3
"""Renew the contact crawl pressure file from operator-approved Prometheus checks."""

import argparse
import concurrent.futures
import datetime
import json
import math
import os
import re
import subprocess
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path


def query_value(endpoint, expression):
    params = urllib.parse.urlencode({"query": expression})
    with urllib.request.urlopen(f"{endpoint.rstrip('/')}/api/v1/query?{params}", timeout=3) as response:
        payload = json.loads(response.read(65_537))
    data = payload["data"]
    if payload["status"] != "success" or payload.get("warnings") or data["resultType"] != "vector" or len(data["result"]) != 1:
        raise ValueError("check must return one instant-vector sample")
    number = float(data["result"][0]["value"][1])
    if not math.isfinite(number):
        raise ValueError("check sample is non-finite")
    return number


def evaluate(checks, query):
    """Return labels of controls whose value or source freshness is unproven."""
    def passes(check):
        try:
            age = query(check["age_query"])
            if not 0 <= age <= check["max_age_seconds"]:
                return False
            value = query(check["query"])
            return check.get("min", -math.inf) <= value <= check.get("max", math.inf)
        except (OSError, KeyError, TypeError, IndexError, ValueError):
            return False

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        return [check["name"] for check, ok in zip(checks, pool.map(passes, checks)) if not ok]


def validate_pressure_checks(data):
    parsed = urllib.parse.urlsplit(data["prometheus"])
    if (
        parsed.scheme not in {"https", "http"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("supply the approved Prometheus base URL without credentials or URL parameters")
    checks = data["checks"]
    if not isinstance(checks, list) or not 1 <= len(checks) <= 12:
        raise ValueError("supply one to twelve bounded aggregate checks")
    names = set()
    for check in checks:
        name = check["name"]
        if not isinstance(name, str) or not name or name in names:
            raise ValueError("each aggregate check needs a unique name")
        names.add(name)
        for key in ("query", "age_query"):
            if not isinstance(check[key], str) or not check[key].strip():
                raise ValueError(f"{name} requires {key}")
        if not any(key in check for key in ("min", "max")):
            raise ValueError(f"{name} requires at least one hard bound")
        for value in (check[key] for key in ("min", "max", "max_age_seconds") if key in check):
            if type(value) not in (int, float) or not math.isfinite(value):
                raise ValueError(f"{name} requires finite numeric thresholds")
        if check.get("max", math.inf) < check.get("min", -math.inf) or check["max_age_seconds"] <= 0:
            raise ValueError(f"{name} has invalid thresholds")


def load_configuration(path):
    data = json.loads(path.read_text(encoding="utf-8"))
    validate_pressure_checks(data)
    if data["mode"] == "scoped_retirement_v1":
        return load_retirement(data)
    lease = data["lease"]
    expires = datetime.datetime.fromisoformat(lease["expires_at"])
    now = datetime.datetime.now(datetime.timezone.utc)
    if not expires.tzinfo or not now < expires <= now + datetime.timedelta(minutes=5):
        raise ValueError("the operator lease requires an expiry within five minutes")
    mode = data["mode"]
    refresh_fields = ("candidate_event_id", "predecessor_event_id", "retirement_wal_bytes")
    retirement_wal = 0
    author = data.get("author")
    if mode in {"first_import_v2", "bounded_refresh_v1"}:
        if not isinstance(author, str) or not re.fullmatch(r"[0-9a-f]{64}", author):
            raise ValueError("the proof requires one explicit canonical author")
    elif mode == "first_import_adaptive_v1":
        if author != "" or not re.fullmatch(r"[0-9a-f]{32}", lease["process"]):
            raise ValueError("adaptive first import requires the running process identity and no explicit author")
    else:
        raise ValueError("the operator lease requires explicit scoped authorization")
    if mode == "bounded_refresh_v1":
        candidate, predecessor = (data.get(key) for key in refresh_fields[:2])
        if not all(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value)
                   for value in (candidate, predecessor)) or candidate == predecessor:
            raise ValueError("the refresh requires distinct candidate and predecessor identities")
        retirement_wal = data.get("retirement_wal_bytes")
        if type(retirement_wal) is not int or retirement_wal <= 0:
            raise ValueError("the refresh requires a separate positive retirement WAL budget")
    elif any(key in data for key in refresh_fields):
        raise ValueError("first import cannot authorize bounded refresh")
    totals = lease["maximum"]
    for field in ("authors", "requests", "bytes", "edges", "first_import_attempts", "wal_bytes"):
        if type(totals[field]) is not int or totals[field] <= 0:
            raise ValueError(f"the operator lease requires a positive integer {field} budget")
    attempts = totals["first_import_attempts"]
    if mode != "first_import_adaptive_v1" and any(totals[field] != 1 for field in ("authors", "requests", "first_import_attempts")):
        raise ValueError("the proof permits exactly one author, relay request and import attempt")
    if mode == "first_import_adaptive_v1" and (attempts != totals["authors"] or totals["requests"] < attempts):
        raise ValueError("adaptive first import requires explicit author, attempt and relay budgets")
    cap = data["max_wal_bytes_per_attempt"]
    if type(cap) is not int or cap <= 0 or cap * attempts + retirement_wal > totals["wal_bytes"] or (
        mode != "first_import_adaptive_v1" and cap + retirement_wal != totals["wal_bytes"]
    ):
        raise ValueError("the operator lease requires a per-attempt WAL charge within the global grant")
    relays = data["relays"]
    relay_limit = totals["requests"] if mode == "first_import_adaptive_v1" else 1
    if not isinstance(relays, list) or not 1 <= len(relays) <= relay_limit or not all(isinstance(url, str) for url in relays):
        raise ValueError("supply the sorted, canonicalized crawler relay allowlist")
    if relays != sorted(set(relays)):
        raise ValueError("the crawler relay allowlist must be sorted and unique")
    for url in relays:
        relay = urllib.parse.urlsplit(url)
        if relay.scheme not in {"ws", "wss"} or not relay.hostname or relay.username or relay.password or relay.fragment:
            raise ValueError("supply the canonicalized, credential-free crawler relay allowlist")
    cap = data["max_requests_per_relay"]
    if type(cap) is not int or not 1 <= cap <= totals["requests"]:
        raise ValueError("the operator lease requires a per-relay cap within the global grant")
    return data, expires


def load_retirement(data):
    now = datetime.datetime.now(datetime.timezone.utc)
    expires = datetime.datetime.fromisoformat(data["valid_until"])
    if not expires.tzinfo or not now < expires <= now + datetime.timedelta(seconds=15):
        raise ValueError("the retirement permit must expire within 15 seconds")
    if not isinstance(data.get("event_id"), str) or not re.fullmatch(r"[0-9a-f]{64}", data["event_id"]):
        raise ValueError("the retirement permit requires one canonical event ID")
    if type(data.get("max_wal_bytes")) is not int or data["max_wal_bytes"] <= 0:
        raise ValueError("the retirement permit requires a positive WAL budget")
    spent_at = data.get("expected_spent_at")
    if spent_at is not None:
        token = datetime.datetime.fromisoformat(spent_at)
        if not token.tzinfo or token >= now:
            raise ValueError("the previous attempt token must be a past UTC timestamp")
    trim = data.get("trim_oversized", False)
    if type(trim) is not bool or (trim and spent_at is None):
        raise ValueError("partial cleanup requires an exact previous attempt token")
    return data, expires


def publish(path, data, healthy_until, safe, reader_gid=None, suspended=False):
    if data["mode"] == "scoped_retirement_v1":
        state = {key: data[key] for key in ("event_id", "valid_until", "max_wal_bytes")}
        for key in ("expected_spent_at", "trim_oversized"):
            if key in data:
                state[key] = data[key]
        state.update(pressure_safe=safe, pressure_healthy_until=healthy_until.isoformat())
    else:
        state = {
            "mode": data["mode"],
            "author": data["author"],
            "lease": data["lease"],
            "relays": data["relays"],
            "max_requests_per_relay": data["max_requests_per_relay"],
            "max_wal_bytes_per_attempt": data["max_wal_bytes_per_attempt"],
            "pressure": {"safe": safe, "healthy_until": healthy_until.isoformat()},
        }
        if data.get("single_use") is True:
            state["single_use"] = True
        if data["mode"] == "bounded_refresh_v1":
            for key in ("candidate_event_id", "predecessor_event_id", "retirement_wal_bytes"):
                state[key] = data[key]
        if suspended:
            state["pressure"]["suspended"] = True
    # The observer writes in the mounted directory and the ingestor reads a
    # whole version. Launch the observer under the mount's intended owner.
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False, encoding="utf-8") as file:
        temporary = Path(file.name)
        try:
            json.dump(state, file)
            file.flush()
            if reader_gid is not None:
                # The ingestor only needs to read the new inode. Keep
                # write authority with the host observer after replacement.
                os.fchown(file.fileno(), -1, reader_gid)
                os.fchmod(file.fileno(), 0o640)
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def read_host_pressure(container, filesystem):
    usage = os.statvfs(filesystem)
    command = [
        "docker", "exec", "--env",
        "PGOPTIONS=-c default_transaction_read_only=on -c statement_timeout=1500ms -c lock_timeout=150ms",
        container, "sh", "-ec",
        'exec psql -XAtq -v ON_ERROR_STOP=1 -U "${POSTGRES_USER:-postgres}" -d "${POSTGRES_DB:-postgres}" "$@"',
        "psql", "-c",
        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint,"
        "       (SELECT coalesce(sum(size),0) FROM pg_ls_waldir())",
    ]
    reply = subprocess.run(command, capture_output=True, text=True, timeout=2.5, check=True)
    wal, retained_wal = map(int, reply.stdout.strip().split("|"))
    return time.monotonic(), usage.f_bavail * usage.f_frsize, wal, retained_wal


def host_failures(previous, current, limits):
    elapsed = current[0] - previous[0]
    generated = current[2] - previous[2]
    failures = []
    if not 0 < elapsed <= 6 or min(current[2], current[3], generated) < 0:
        failures.append("host_wal_freshness")
    elif generated / elapsed > limits["max_generated_wal_bytes_per_second"]:
        failures.append("generated_wal")
    if current[1] < limits["min_free_bytes"]:
        failures.append("available_disk")
    if current[3] > limits["max_retained_wal_bytes"]:
        failures.append("retained_wal")
    return failures


def local_controls(args, data):
    container, filesystem = args.local_guard
    limits = data.get("local_limits", {})
    fields = ("min_free_bytes", "max_retained_wal_bytes", "max_generated_wal_bytes_per_second")
    if not re.fullmatch(r"[0-9A-Za-z][0-9A-Za-z_.-]{0,127}", container) or any(
        type(limits.get(name)) is not int or limits[name] <= 0 for name in fields
    ):
        raise ValueError("the local guard requires an exact container and three positive local limits")
    return container, filesystem, limits


def guarded_once(args, data, expiry):
    # The observer publishes only one safe inode. All later writes revoke it.
    # A killed observer also leaves the permit with a short, fixed expiry.
    started = datetime.datetime.now(datetime.timezone.utc)
    expiry = min(expiry, started + datetime.timedelta(seconds=45))
    container, filesystem, limits = local_controls(args, data)
    authorized = False
    try:
        failures = evaluate(data["checks"], lambda expr: query_value(data["prometheus"], expr))
        if not failures and datetime.datetime.now(datetime.timezone.utc) < expiry:
            previous = read_host_pressure(container, filesystem)
            time.sleep(2)
            current = read_host_pressure(container, filesystem)
            failures = host_failures(previous, current, limits)
            if not failures and datetime.datetime.now(datetime.timezone.utc) < expiry:
                publish(args.output, data, expiry, True, args.reader_gid)
                authorized = True
                print(f"Pilot permit issued. Free bytes={current[1]}, retained WAL bytes={current[3]}.", flush=True)
                while not failures and datetime.datetime.now(datetime.timezone.utc) < expiry:
                    previous = current
                    time.sleep(2)
                    current = read_host_pressure(container, filesystem)
                    failures = host_failures(previous, current, limits)
        if failures:
            print("Pilot stopped. Unverified controls: " + ", ".join(failures), flush=True)
            return 1
        if not authorized:
            print("Pilot stopped. Permit expired before safe host observations.", flush=True)
            return 1
        return 0
    except (OSError, ValueError, subprocess.SubprocessError):
        print("Pilot stopped. Local disk or WAL telemetry unavailable.", flush=True)
        return 1
    finally:
        publish(args.output, data, expiry, False, args.reader_gid)


def permit_scope(data):
    return {**data, "lease": {key: value for key, value in data["lease"].items() if key != "expires_at"}}


def guarded_adaptive(args, data, expiry):
    container, filesystem, limits = local_controls(args, data)
    scope = permit_scope(data)
    try:
        while True:
            started = datetime.datetime.now(datetime.timezone.utc)
            if started >= expiry:
                return 0
            renewed, deadline = load_configuration(args.config)
            if permit_scope(renewed) != scope or deadline < expiry:
                raise ValueError("adaptive renewal changed scope, resources, controls or shortened the deadline")
            failures = evaluate(data["checks"], lambda expr: query_value(data["prometheus"], expr))
            previous = read_host_pressure(container, filesystem)
            time.sleep(2)
            current = read_host_pressure(container, filesystem)
            failures.extend(host_failures(previous, current, limits))
            observed = datetime.datetime.now(datetime.timezone.utc)
            healthy_until = min(deadline, started + datetime.timedelta(seconds=30))
            if failures or observed >= min(expiry, healthy_until):
                print("Adaptive crawl stopped. Unverified controls: " + (", ".join(failures) or "heartbeat deadline"), flush=True)
                return 1
            data, expiry = renewed, deadline
            publish(args.output, data, healthy_until, True, args.reader_gid)
            while datetime.datetime.now(datetime.timezone.utc) < min(expiry, observed + datetime.timedelta(seconds=5)):
                previous = current
                time.sleep(2)
                current = read_host_pressure(container, filesystem)
                failures = host_failures(previous, current, limits)
                if failures:
                    print("Adaptive crawl stopped. Unverified controls: " + ", ".join(failures), flush=True)
                    return 1
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as err:
        print(f"Adaptive crawl stopped. {type(err).__name__} in the local guard or renewal.", flush=True)
        return 1
    finally:
        publish(args.output, data, expiry, False, args.reader_gid)


def observe_recoverable_adaptive(args, data, expiry):
    container, filesystem, limits = local_controls(args, data)
    scope = permit_scope(data)
    try:
        previous_permit = json.loads(args.output.read_text(encoding="utf-8"))
    except FileNotFoundError:
        previous_permit = {}
    if previous_permit.get("lease", {}).get("process") == data["lease"]["process"]:
        raise ValueError("a restarted observer cannot rebase WAL for an existing process grant")

    def aggregates():
        return evaluate(data["checks"], lambda expression: query_value(data["prometheus"], expression))

    checks = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        previous = read_host_pressure(container, filesystem)
        initial_wal = previous[2]
        aggregate_start = time.monotonic()
        pending = checks.submit(aggregates)
        verified_at = None
        paused = False
        quiet_since = None
        while datetime.datetime.now(datetime.timezone.utc) < expiry:
            time.sleep(2)
            current = read_host_pressure(container, filesystem)
            now = datetime.datetime.now(datetime.timezone.utc)
            if now >= expiry:
                return 0
            failures = host_failures(previous, current, limits)
            if current[2] - initial_wal >= data["lease"]["maximum"]["wal_bytes"]:
                failures.append("grant_wal_budget")
            terminal = [failure for failure in failures if failure != "generated_wal"]
            if pending.done():
                terminal.extend(pending.result())
                verified_at = aggregate_start
                aggregate_start = time.monotonic()
                pending = checks.submit(aggregates)
            if time.monotonic() - (aggregate_start if verified_at is None else verified_at) >= 15:
                terminal.append("aggregate_freshness")
            if terminal:
                print("Adaptive crawl stopped. Unverified controls: " + ", ".join(terminal), flush=True)
                return 1
            paused, quiet_since = recoverable_wal_state(previous, current, limits, failures, paused, quiet_since)
            previous = current
            if verified_at is None:
                continue
            renewed, deadline = load_configuration(args.config)
            if permit_scope(renewed) != scope or deadline < expiry:
                raise ValueError("adaptive renewal changed scope, resources, controls or shortened the deadline")
            if not paused:
                data, expiry = renewed, deadline
            aggregate_remaining = 15 - (time.monotonic() - verified_at)
            healthy_until = min(expiry, now + datetime.timedelta(seconds=min(10, aggregate_remaining)))
            publish(args.output, data, healthy_until, not paused, args.reader_gid, suspended=paused)
        return 0
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as err:
        print(f"Adaptive crawl stopped. {type(err).__name__} in the local guard or renewal.", flush=True)
        return 1
    finally:
        try:
            publish(args.output, data, expiry, False, args.reader_gid)
        finally:
            checks.shutdown(wait=False, cancel_futures=True)


def recoverable_wal_state(previous, current, limits, failures, paused, quiet_since):
    rate = (current[2] - previous[2]) / (current[0] - previous[0])
    if "generated_wal" in failures:
        if not paused:
            print(f"Adaptive crawl suspended. Cluster WAL rate={rate:.0f} B/s.", flush=True)
        return True, None
    if not paused:
        return False, None
    if rate > limits["max_generated_wal_bytes_per_second"] * 0.75:
        return True, None
    quiet_since = previous[0] if quiet_since is None else quiet_since
    if current[0] - quiet_since < 30:
        return True, quiet_since
    print("Adaptive crawl resumed after 30 seconds of lower WAL pressure.", flush=True)
    return False, None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="reviewed JSON with lease and aggregate pressure checks")
    parser.add_argument("output", type=Path, help="operator-owned pressure file path")
    parser.add_argument("--reader-gid", type=int, help="numeric group that can read the atomically replaced file")
    parser.add_argument("--once", action="store_true", help="evaluate and write one heartbeat")
    parser.add_argument("--resume-after-wal-brake", action="store_true",
                        help="resume only the existing adaptive grant after sustained lower WAL pressure")
    parser.add_argument("--local-guard", nargs=2, metavar=("POSTGRES_CONTAINER", "FILESYSTEM"),
                        help="fence a one-shot permit with live filesystem and cluster WAL checks")
    args = parser.parse_args()
    if args.reader_gid is not None and not 0 <= args.reader_gid < 2**32 - 1:
        parser.error("reader group must be a valid numeric gid")
    try:
        data, expiry = load_configuration(args.config)
        if data["mode"] == "first_import_adaptive_v1":
            if args.once or not args.local_guard:
                raise ValueError("adaptive first import requires continuous local disk and WAL checks")
            if args.resume_after_wal_brake:
                return observe_recoverable_adaptive(args, data, expiry)
            return guarded_adaptive(args, data, expiry)
        if args.resume_after_wal_brake:
            raise ValueError("only an adaptive first-import grant can resume after generated WAL pressure")
        if args.local_guard:
            if not args.once:
                raise ValueError("--local-guard requires --once")
            return guarded_once(args, data, expiry)
    except (OSError, KeyError, TypeError, ValueError) as err:
        parser.error(str(err))
    if data["mode"] == "scoped_retirement_v1" and not args.once:
        parser.error("scoped retirement requires --once")
    while True:
        started = datetime.datetime.now(datetime.timezone.utc)
        if started >= expiry:
            publish(args.output, data, expiry, False, args.reader_gid)
            return 0
        failures = evaluate(data["checks"], lambda expr: query_value(data["prometheus"], expr))
        observed = datetime.datetime.now(datetime.timezone.utc)
        # A slow check cannot carry its oldest observation forward indefinitely.
        safe = not failures and observed < min(expiry, started + datetime.timedelta(seconds=45))
        publish(args.output, data, min(expiry, started + datetime.timedelta(seconds=45)), safe, args.reader_gid)
        if not safe:
            print("Pilot stopped. Unverified controls: " + (", ".join(failures) or "heartbeat deadline"))
            return 1
        if args.once:
            return 0
        time.sleep(10)


if __name__ == "__main__":
    raise SystemExit(main())
