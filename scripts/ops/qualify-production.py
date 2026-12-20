#!/usr/bin/env python3
"""Judge captured production evidence without changing deployment state.

`--fixture DIR` reads sanitized files. Live collection is intentionally absent
so this tool cannot become a second release controller or Coolify trigger.

Prints two results:
  correctness: pass|fail
  operational: ok|warning

A missing or unreadable required observation is unavailable, not healthy.
Operational warnings do not rewrite a correctness pass into a deploy failure.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


REQUIRED_ROLES = ("api", "ingestor", "worker", "edge")
OPTIONAL_ROLES = ("trust_worker", "meilisearch")
SHA_LEN = 40


class Unavailable(Exception):
    pass


def read_text(root: Path, name: str) -> str:
    path = root / name
    if not path.exists():
        raise Unavailable(name)
    return path.read_text().strip()


def read_json(root: Path, name: str):
    raw = read_text(root, name)
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise Unavailable(f"{name} is not JSON") from exc


def valid_sha(value: object) -> bool:
    return isinstance(value, str) and len(value) == SHA_LEN and all(ch in "0123456789abcdef" for ch in value)


def judge(root: Path) -> dict:
    failures: list[str] = []
    warnings: list[str] = []
    unavailable: list[str] = []
    notes: list[str] = []

    try:
        expected = read_text(root, "expected_sha")
    except Unavailable as exc:
        expected = ""
        unavailable.append(str(exc))
        failures.append("expected serving revision is unavailable")
    if expected and not valid_sha(expected):
        failures.append("expected serving revision is not an exact source SHA")

    try:
        readback = read_json(root, "readback.json")
    except Unavailable as exc:
        readback = []
        unavailable.append(str(exc))
        failures.append("serving readback is unavailable")

    roles = {}
    if isinstance(readback, list):
        for row in readback:
            if isinstance(row, dict) and isinstance(row.get("role"), str):
                roles[row["role"]] = row
    elif isinstance(readback, dict) and isinstance(readback.get("roles"), list):
        for row in readback["roles"]:
            if isinstance(row, dict) and isinstance(row.get("role"), str):
                roles[row["role"]] = row
    else:
        failures.append("serving readback has an unexpected shape")

    observed_sources = set()
    for role in REQUIRED_ROLES:
        row = roles.get(role)
        if row is None:
            failures.append(f"{role} serving identity is unavailable")
            continue
        if row.get("container_count") not in (None, 1):
            failures.append(f"{role} does not have exactly one running container")
            continue
        source = row.get("source")
        health = row.get("health")
        if not valid_sha(source):
            failures.append(f"{role} serving revision is unavailable")
        else:
            observed_sources.add(source)
            if expected and source != expected:
                failures.append(f"{role} serving revision does not match the expected source")
        if health != "healthy":
            failures.append(f"{role} health is {health or 'unavailable'}")
        notes.append(f"role {role}: source {source or 'unavailable'}, health {health or 'unavailable'}")

    for role in OPTIONAL_ROLES:
        row = roles.get(role)
        if row is None:
            warnings.append(f"{role} serving identity was not observed")
            continue
        source = row.get("source")
        health = row.get("health")
        if role != "meilisearch" and valid_sha(source):
            observed_sources.add(source)
            if expected and source != expected:
                failures.append(f"{role} serving revision does not match the expected source")
        if health not in ("healthy", "none"):
            warnings.append(f"{role} health is {health or 'unavailable'}")

    if len(observed_sources) > 1:
        failures.append("serving roles do not share one exact source revision")

    for name, key, want in (("health.json", "status", "ok"), ("ready.json", "status", "ready")):
        try:
            document = read_json(root, name)
        except Unavailable as exc:
            unavailable.append(str(exc))
            failures.append(f"{name} is unavailable")
            continue
        if not isinstance(document, dict):
            failures.append(f"{name} is not an object")
            continue
        if document.get("observation") == "unavailable":
            unavailable.append(name)
            failures.append(f"{name} observation is unavailable")
            continue
        if document.get(key) != want:
            failures.append(f"{name} did not report {want}")

    try:
        storage = read_json(root, "storage.json")
    except Unavailable:
        unavailable.append("storage.json")
        warnings.append("storage pressure observation is unavailable")
        storage = None
    if isinstance(storage, dict):
        if storage.get("observation") == "unavailable":
            unavailable.append("storage")
            warnings.append("storage pressure observation is unavailable")
        elif storage.get("stale") is True:
            warnings.append("storage pressure observation is stale")
        level = storage.get("level")
        if level in ("warn", "aggressive", "disable_hydration", "pause_candidate", "watch", "hold", "protect", "emergency"):
            warnings.append(f"storage pressure is {level}")
        elif level not in (None, "normal"):
            warnings.append("storage pressure level is unrecognized")

    try:
        workers = read_json(root, "workers.json")
    except Unavailable:
        unavailable.append("workers.json")
        warnings.append("scheduler or worker progress observation is unavailable")
        workers = None
    if isinstance(workers, dict):
        if workers.get("observation") == "unavailable":
            unavailable.append("workers")
            warnings.append("scheduler or worker progress observation is unavailable")
        elif workers.get("stale") is True:
            warnings.append("scheduler or worker progress observation is stale")
        elif workers.get("progressing") is False and workers.get("idle") is not True:
            warnings.append("worker progress is delayed")
        if workers.get("coverage") not in (None, "complete"):
            warnings.append(f"worker monitoring coverage is {workers.get('coverage')}")

    try:
        coverage = read_json(root, "coverage.json")
    except Unavailable:
        unavailable.append("coverage.json")
        warnings.append("monitoring coverage observation is unavailable")
        coverage = None
    if isinstance(coverage, dict):
        if coverage.get("observation") == "unavailable":
            unavailable.append("coverage")
            warnings.append("monitoring coverage observation is unavailable")
        for item in coverage.get("monitors") or []:
            if not isinstance(item, dict):
                continue
            status = item.get("status")
            ident = item.get("id") or "monitor"
            if status in ("unavailable", "unknown"):
                warnings.append(f"{ident} observation is {status}")
            elif status not in (None, "healthy"):
                kind = item.get("failure_kind") or "operational"
                if kind in ("deploy", "schema", "revision"):
                    failures.append(f"{ident} failed because of the deploy")
                else:
                    warnings.append(f"{ident} is {status}; independent failure is not a rollback")

    correctness = "fail" if failures else "pass"
    operational = "warning" if warnings or unavailable else "ok"
    return {
        "correctness": correctness,
        "operational": operational,
        "expected_sha": expected or None,
        "failures": failures,
        "warnings": warnings,
        "unavailable": unavailable,
        "notes": notes,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", required=True, help="Directory of captured sanitized evidence")
    parser.add_argument("--json", action="store_true", help="Emit the bounded structured judgment")
    args = parser.parse_args()
    result = judge(Path(args.fixture))
    if args.json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        for line in result["notes"]:
            print(line)
        for line in result["warnings"]:
            print(f"operational warning: {line}")
        for line in result["failures"]:
            print(line)
        print(f"correctness: {result['correctness']}")
        print(f"operational: {result['operational']}")
    if result["correctness"] != "pass":
        sys.exit(1)


if __name__ == "__main__":
    main()
