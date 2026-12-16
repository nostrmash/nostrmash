#!/usr/bin/env python3
"""Restore empty NostrMash indexes after operator-confirmed removal."""

import argparse
from datetime import datetime
import http.client
from ipaddress import ip_address
import json
from pathlib import Path
import re
import subprocess
import time


INDEXES = ("documents", "notes", "profiles")
ACTIVE_TASKS = "/tasks?statuses=enqueued,processing&limit=1"


def timestamp(value):
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("a timestamp lacks a timezone")
    return result


def dedicated_api(project):
    if not re.fullmatch(r"[a-z0-9]{12,64}", project):
        raise ValueError("expected the exact dedicated Compose project identifier")
    matches = subprocess.check_output([
        "docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={project}",
        "--filter", "label=com.docker.compose.service=meilisearch",
    ], text=True, timeout=5).splitlines()
    if len(matches) != 1:
        raise ValueError("expected one running dedicated Meilisearch container")
    container, = json.loads(subprocess.check_output(["docker", "inspect", matches[0]], timeout=5))
    if not any(mount.get("Name") == f"{project}_meili-data-v2" and mount["Destination"] == "/meili_data"
               for mount in container["Mounts"]):
        raise ValueError("dedicated Meilisearch mount does not match")
    host = str(ip_address(container["NetworkSettings"]["Networks"][project]["IPAddress"]))
    env = dict(item.split("=", 1) for item in container["Config"]["Env"])
    key = env["MEILI_MASTER_KEY"]
    if not key:
        raise ValueError("the dedicated service has no configured key")

    def request(method, path, body=None):
        connection = http.client.HTTPConnection(host, 7700, timeout=5)
        try:
            connection.request(method, path, body=None if body is None else json.dumps(body), headers={
                "Authorization": f"Bearer {key}", "Content-Type": "application/json",
            })
            response = connection.getresponse()
            if response.status not in (200, 201, 202):
                raise ValueError(f"Meilisearch {method} {path} returned {response.status}")
            return json.loads(response.read(4 * 1024 * 1024 + 1))
        finally:
            connection.close()

    return request


def wait_for_task(api, accepted, index, task_type):
    task_id = accepted["taskUid"]
    until = time.monotonic() + 240
    while time.monotonic() < until:
        task = api("GET", f"/tasks/{task_id}")
        if task["indexUid"] != index or task["type"] != task_type:
            raise ValueError(f"unexpected receipt for {index}")
        if task["status"] == "succeeded":
            return
        if task["status"] not in ("enqueued", "processing"):
            raise ValueError(f"task {task_id} for {index} did not succeed")
        time.sleep(2)
    raise ValueError(f"task {task_id} for {index} exceeded the wait limit")


def restore(api, snapshot, receipts, not_before, *, check_only=False):
    if set(snapshot) != set(INDEXES) or set(receipts) != set(INDEXES) or len(set(receipts.values())) != 3:
        raise ValueError("expected settings and distinct task receipts for exactly the three approved indexes")
    deleted_at = {}
    for index in INDEXES:
        settings = snapshot[index]["settings"]
        primary_key = snapshot[index]["primaryKey"]
        if not isinstance(settings, dict) or settings.get("embedders") or not (primary_key is None or isinstance(primary_key, str)):
            raise ValueError(f"settings for {index} require review before restoration")
        task_id = receipts[index]
        if type(task_id) is not int or task_id < 0:
            raise ValueError(f"invalid task identifier for {index}")
        task = api("GET", f"/tasks/{task_id}")
        if (task["uid"], task["indexUid"], task["type"], task["status"]) != (
            task_id, index, "indexDeletion", "succeeded",
        ) or timestamp(task["enqueuedAt"]) < not_before:
            raise ValueError(f"no successful removal receipt for {index} in this window")
        deleted_at[index] = timestamp(task["finishedAt"])

    if api("GET", ACTIVE_TASKS)["results"]:
        raise ValueError("Meilisearch tasks are still active")
    page = api("GET", "/indexes?limit=4")
    existing = {item["uid"]: item for item in page["results"]}
    if page["total"] != len(existing) or not existing.keys() <= set(INDEXES):
        raise ValueError("unexpected index inventory")
    stats = api("GET", "/stats")["indexes"]
    for index, info in existing.items():
        if (timestamp(info["createdAt"]) <= deleted_at[index]
                or stats[index]["numberOfDocuments"] != 0
                or info["primaryKey"] != snapshot[index]["primaryKey"]):
            raise ValueError(f"{index} is not an empty index from this restore")
    if check_only:
        return

    for index in INDEXES:
        if index not in existing:
            wait_for_task(api, api("POST", "/indexes", {
                "uid": index, "primaryKey": snapshot[index]["primaryKey"],
            }), index, "indexCreation")
        path = f"/indexes/{index}/settings"
        settings = snapshot[index]["settings"]
        if api("GET", path) != settings:
            wait_for_task(api, api("PATCH", path, settings), index, "settingsUpdate")
        if api("GET", path) != settings:
            raise ValueError(f"restored settings differ for {index}")
    restore(api, snapshot, receipts, not_before, check_only=True)
    if set(api("GET", "/stats")["indexes"]) != set(INDEXES):
        raise ValueError("expected all three restored indexes")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--settings", type=Path, required=True)
    parser.add_argument("--handoff-utc", type=timestamp, required=True)
    parser.add_argument("--check-only", action="store_true")
    for index in INDEXES:
        parser.add_argument(f"--{index}-task", type=int, required=True)
    args = parser.parse_args()
    try:
        snapshot = json.loads(args.settings.read_text())
        receipts = {index: getattr(args, f"{index}_task") for index in INDEXES}
        restore(dedicated_api(args.project), snapshot, receipts, args.handoff_utc, check_only=args.check_only)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        # Parsing and transport exceptions may contain private configuration values.
        if type(error) is ValueError:
            parser.exit(1, f"Restore held: {error}\n")
        parser.exit(1, "Restore held: Docker, task evidence or Meilisearch settings unavailable\n")
    print("Operator receipts and scoped empty-index inventory verified" if args.check_only
          else "Three empty NostrMash indexes match the recorded settings")


if __name__ == "__main__":
    main()
