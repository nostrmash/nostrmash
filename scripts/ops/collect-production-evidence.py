#!/usr/bin/env python3
"""Capture read-only production evidence for offline qualification.

This helper uses the existing production readback and HTTP health interfaces.
It does not deploy, restart, or change Coolify state. The expected revision
must be supplied by the operator and is never inferred from the observation.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
READBACK = ROOT / "scripts" / "ops" / "production-readback.py"


def valid_sha(value: str) -> bool:
    return len(value) == 40 and all(ch in "0123456789abcdef" for ch in value)


def stamp() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def fetch_json(url: str) -> dict:
    request = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": "nostrmash-qualify-production/1"},
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        payload = json.loads(response.read().decode())
    if not isinstance(payload, dict):
        raise ValueError(f"{url} did not return an object")
    payload["observed_at"] = stamp()
    return payload


def normalize_readback(rows: list) -> list:
    normalized = []
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("readback row is not an object")
        item = dict(row)
        if "container_count" not in item and item.get("source"):
            item["container_count"] = 1
        normalized.append(item)
    return normalized


def copy_or_unavailable(source: Path | None, target: Path, kind: str) -> None:
    if source is None:
        target.write_text(json.dumps({"observation": "unavailable", "reason": f"{kind} was not collected"}) + "\n")
        return
    target.write_text(source.read_text())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-sha", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--api-url", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--storage")
    parser.add_argument("--workers")
    parser.add_argument("--coverage")
    args = parser.parse_args()
    expected = args.expected_sha.strip().lower()
    if not valid_sha(expected):
        raise SystemExit("expected SHA must be a 40-character lowercase hex commit")
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "expected_sha").write_text(expected + "\n")
    try:
        raw = subprocess.check_output(
            [sys.executable, "-B", str(READBACK), "--project", args.project],
            text=True,
            timeout=20,
        )
        rows = json.loads(raw)
        if not isinstance(rows, list):
            raise ValueError("production readback did not return a list")
        (out / "readback.json").write_text(json.dumps(normalize_readback(rows), indent=2) + "\n")
    except (OSError, subprocess.SubprocessError, ValueError, json.JSONDecodeError) as exc:
        raise SystemExit(f"serving readback is unavailable: {exc}") from exc
    api = args.api_url.rstrip("/")
    try:
        (out / "health.json").write_text(json.dumps(fetch_json(api + "/health")) + "\n")
        (out / "ready.json").write_text(json.dumps(fetch_json(api + "/ready")) + "\n")
    except (urllib.error.URLError, TimeoutError, ValueError, json.JSONDecodeError) as exc:
        raise SystemExit(f"health or readiness observation is unavailable: {exc}") from exc
    copy_or_unavailable(Path(args.storage) if args.storage else None, out / "storage.json", "storage")
    copy_or_unavailable(Path(args.workers) if args.workers else None, out / "workers.json", "workers")
    copy_or_unavailable(Path(args.coverage) if args.coverage else None, out / "coverage.json", "coverage")
    print(out)


if __name__ == "__main__":
    main()
