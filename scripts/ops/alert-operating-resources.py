#!/usr/bin/env python3
"""Extend the existing Alertmanager route with ordinary admission warnings."""
import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
from urllib.request import Request, urlopen


WARNINGS = {"durable-capacity", "physical-capacity"}
HOLDS = {"durable-ceiling", "physical-reserve", "measurement-unavailable", "resource-identity"}


def alert_reasons(records, lease, now):
    reasons = set()
    try:
        age = (now - datetime.fromisoformat(lease["observed_at"])).total_seconds()
        if not 0 <= age < 15 or type(lease["allow"]) is not bool:
            reasons.add("stale-admission-lease")
    except (KeyError, TypeError, ValueError):
        reasons.add("missing-admission-lease")
    for row in reversed(records):
        if (row.get("policy") == "operating-v1"
                and "warnings" in row and "holds" in row):
            reasons.update(WARNINGS.intersection(row["warnings"]))
            reasons.update(HOLDS.intersection(row["holds"]))
            break
    return sorted(reasons)


def journal_rows():
    result = subprocess.run(
        ["journalctl", "-u", "nostrmash-v2-admission.service", "-n", "240", "--no-pager", "-o", "cat"],
        text=True, capture_output=True, timeout=5, check=True,
    )
    rows = []
    for line in result.stdout.splitlines():
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict):
            rows.append(value)
    return rows


def send_alert(container, reasons, now):
    addresses = json.loads(subprocess.check_output(
        ["docker", "inspect", "--format", "{{json .NetworkSettings.Networks}}", container],
        text=True, timeout=5,
    ))
    ip = next(network["IPAddress"] for network in addresses.values() if network["IPAddress"])
    alert = [{
        "labels": {"alertname": "NostrMashOperatingResourcePressure", "severity": "warning"},
        "annotations": {"summary": "NostrMash admission resource pressure", "description": ", ".join(reasons)},
        "endsAt": (now + timedelta(minutes=25)).isoformat(),
    }]
    request = Request(f"http://{ip}:9093/api/v2/alerts", data=json.dumps(alert).encode(),
                      headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=5) as response:
        print("Alertmanager accepted", response.status, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lease", type=Path)
    parser.add_argument("--alertmanager-container", required=True)
    parser.add_argument("--check", action="store_true", help="evaluate the published state without sending an alert")
    args = parser.parse_args()
    try:
        lease = json.loads(args.lease.read_text())
    except (OSError, ValueError):
        lease = {}
    now = datetime.now(timezone.utc)
    reasons = alert_reasons(journal_rows(), lease, now)
    if args.check:
        print(json.dumps({"policy": "operating-v1", "alert_reasons": reasons}))
    elif reasons:
        send_alert(args.alertmanager_container, reasons, now)


if __name__ == "__main__":
    main()
