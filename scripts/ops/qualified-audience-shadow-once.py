#!/usr/bin/env python3
"""Supervise one qualification-shadow command with live pressure checks."""

import argparse
import importlib.util
import json
import re
import subprocess
import time
from pathlib import Path


REQUIRED_PRESSURE_CHECKS = {
    "queue_age",
    "dead_letter_ratio",
    "api_errors",
    "critical_db_latency",
    "db_pool_utilization",
    "db_pool_waits",
    "trust_idle",
    "trust_publication_age",
    "trust_memory",
}


def load_observer():
    path = Path(__file__).with_name("crawl-pilot-observer.py")
    spec = importlib.util.spec_from_file_location("crawl_observer", path)
    observer = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(observer)
    return observer


def run_shadow(observer, config, container, filesystem, command, *, before_start=None):
    limits = config["local_limits"]
    for field in ("min_free_bytes", "max_retained_wal_bytes",
                  "max_generated_wal_bytes_per_second", "max_generated_wal_bytes"):
        if type(limits[field]) is not int or limits[field] <= 0:
            raise ValueError(f"{field} must have a positive integer limit")
    if limits["min_free_bytes"] < 100_000_000_000:
        raise ValueError("the filesystem floor cannot be below the 100 GB operating reserve")
    if not re.fullmatch(r"[0-9A-Za-z][0-9A-Za-z_.-]{0,127}", container):
        raise ValueError("supply the exact PostgreSQL container identity")

    observer.validate_pressure_checks(config)
    labels = {check["name"] for check in config["checks"]}
    missing = REQUIRED_PRESSURE_CHECKS - labels
    if missing:
        raise ValueError("missing mandatory controls: " + ", ".join(sorted(missing)))
    if any(check["max_age_seconds"] > 90 for check in config["checks"]):
        raise ValueError("pressure-source samples must be at most 90 seconds old")
    endpoint = config["prometheus"]
    current = observer.read_host_pressure(container, filesystem)
    start_wal = current[2]
    started = time.monotonic()
    child = None
    try:
        while time.monotonic() - started < 180:
            if child is not None and child.poll() is not None:
                return child.returncode
            failures = observer.evaluate(
                config["checks"], lambda expression: observer.query_value(endpoint, expression))
            previous = current
            current = observer.read_host_pressure(container, filesystem)
            failures.extend(observer.host_failures(previous, current, limits))
            if current[2] - start_wal > limits["max_generated_wal_bytes"]:
                failures.append("total_generated_wal")
            if failures:
                raise ValueError(
                    "unverified controls: " + ", ".join(failures)
                    + f"; window_seconds={current[0] - previous[0]:.3f}"
                    + f" window_generated_wal_bytes={current[2] - previous[2]}"
                    + f" total_generated_wal_bytes={current[2] - start_wal}"
                    + f" retained_wal_bytes={current[3]} free_bytes={current[1]}"
                )
            if child is None:
                if before_start is not None:
                    before_start()
                child = subprocess.Popen(command, stdin=subprocess.PIPE, text=True)
            now_ms = time.time_ns() // 1_000_000
            try:
                child.stdin.write(f"ready {now_ms}\n")
                child.stdin.flush()
            except BrokenPipeError:
                return child.wait(timeout=2)
            try:
                return child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                continue
        raise ValueError("shadow supervisor deadline reached")
    finally:
        if child is not None:
            try:
                child.stdin.close()
            except BrokenPipeError:
                pass
            try:
                child.wait(timeout=8)
            except subprocess.TimeoutExpired:
                child.terminate()
                child.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("postgres_container")
    parser.add_argument("filesystem")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command
    if command[:1] == ["--"]:
        command = command[1:]
    if not command or command[-1] not in ("qualification-shadow-once", "qualification-publish-once"):
        parser.error("supply the one-shot trust_worker command as exact arguments")
    try:
        config = json.loads(args.config.read_text(encoding="utf-8"))
        return run_shadow(load_observer(), config, args.postgres_container, args.filesystem, command)
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as err:
        parser.exit(1, f"Qualification shadow stopped: {err}\n")


if __name__ == "__main__":
    raise SystemExit(main())
