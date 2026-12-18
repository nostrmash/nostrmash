#!/usr/bin/env python3
"""Plan or submit a bounded Meilisearch task-history pilot from its operator host."""

import argparse
from collections import Counter
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time
import urllib.parse
import urllib.request


EXPECTED_VERSION = "1.56.0"
MAX_BATCH = 500
MAX_HOUR = 3
MIN_AGE = dt.timedelta(days=14)
TERMINAL = {"succeeded", "failed", "canceled"}


def utc(value):
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError("task did not contain an absolute timestamp")
    return parsed.astimezone(dt.timezone.utc)


def filters(cutoff):
    return {"statuses": "succeeded", "types": "documentAdditionOrUpdate",
            "beforeFinishedAt": cutoff.isoformat()}


def plan(api, now):
    if api("/version")["pkgVersion"] != EXPECTED_VERSION:
        raise RuntimeError("engine version differs from the rehearsed version")
    cutoff = now - MIN_AGE
    page = api("/tasks", query={**filters(cutoff), "limit": MAX_BATCH, "reverse": "true"})
    uids = set()
    for task in page["results"]:
        uid = task["uid"]
        if (type(uid) is not int or uid < 0 or uid in uids or task["status"] != "succeeded"
                or task["type"] != "documentAdditionOrUpdate" or utc(task["finishedAt"]) >= cutoff):
            raise RuntimeError("the task page failed independent eligibility verification")
        uids.add(uid)
    if len(uids) > MAX_BATCH:
        raise RuntimeError("the selected UID count exceeds the cap")
    selection = sorted(uids)
    digest = hashlib.sha256(json.dumps(selection, separators=(",", ":")).encode()).hexdigest()
    return {"cutoff": cutoff.isoformat(), "uids": selection, "digest": digest, "total": page["total"],
            "indexes": dict(Counter(task.get("indexUid") or "unknown" for task in page["results"])),
            "oldest_finished_at": min((utc(task["finishedAt"]) for task in page["results"]), default=cutoff).isoformat()}


def reserve(state, now, digest, pilot):
    if any(entry["state"] == "unknown" for entry in state):
        raise RuntimeError("reconcile the ambiguous previous request before continuing")
    if pilot and any(entry.get("pilot") for entry in state):
        raise RuntimeError("the one-shot pilot already has an attempted submission")
    within_hour = [entry for entry in state if utc(entry["at"]) > now - dt.timedelta(hours=1)]
    if len(within_hour) >= MAX_HOUR:
        raise RuntimeError("the rolling hourly limit has been reached")
    entry = {"at": now.isoformat(), "state": "unknown", "digest": digest, "pilot": pilot}
    # Keep one-shot evidence and the rolling window in the durable interlock.
    # An ambiguous submission above is never discarded by age.
    state[:] = [record for record in state if record.get("pilot") or record in within_hour]
    state.append(entry)
    return entry


def write_state(path, state):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as handle:
        temp = Path(handle.name)
        try:
            json.dump(state, handle)
            handle.flush()
            os.fsync(handle.fileno())
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def execute(api, selection, state_path, now, *, pilot):
    if not selection["uids"]:
        raise RuntimeError("empty task selection")
    path = state_path.resolve()
    with path.with_suffix(path.suffix + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        current = plan(api, now)
        if current["digest"] != selection["digest"] or current["uids"] != selection["uids"]:
            raise RuntimeError("eligibility changed since the selection was verified")
        active = api("/tasks", query={"statuses": "enqueued,processing", "limit": 1})
        if active["total"]:
            raise RuntimeError("search has outstanding tasks")
        query = {**filters(utc(selection["cutoff"])), "limit": MAX_BATCH,
                 "uids": ",".join(map(str, selection["uids"]))}
        recheck = api("/tasks", query=query)["results"]
        if (sorted(task["uid"] for task in recheck) != selection["uids"]
                or any(task["status"] != "succeeded" or task["type"] != "documentAdditionOrUpdate"
                       or utc(task["finishedAt"]) >= utc(selection["cutoff"]) for task in recheck)):
            raise RuntimeError("exact UID eligibility changed before submission")

        state = json.loads(path.read_text()) if path.exists() else []
        entry = reserve(state, now, selection["digest"], pilot)
        # A lost response can mask a successful submission. Persist the
        # intent first and require reconciliation rather than retrying.
        write_state(path, state)
        response = api("/tasks", method="DELETE", query={k: v for k, v in query.items() if k != "limit"})
        uid = response["taskUid"]
        entry["task_uid"] = uid
        write_state(path, state)
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            task = api(f"/tasks/{uid}")
            if task["status"] in TERMINAL:
                deleted = (task.get("details") or {}).get("deletedTasks")
                if task["type"] != "taskDeletion" or task["status"] != "succeeded" or deleted != len(selection["uids"]):
                    raise RuntimeError("task cleanup result requires reconciliation")
                remaining = api("/tasks", query={"uids": query["uids"], "limit": 1})
                if remaining["total"]:
                    raise RuntimeError("deleted UID set is still visible")
                entry.update(state="verified", deleted=deleted)
                write_state(path, state)
                return dict(entry)
            time.sleep(.2)
        raise TimeoutError("cleanup task still unresolved; state remains locked against resubmission")


def api_client(url, key):
    def call(path, *, query=None, method="GET"):
        if query:
            path += "?" + urllib.parse.urlencode(query)
        req = urllib.request.Request(url.rstrip("/") + path, method=method,
                                     headers={"Authorization": "Bearer " + key})
        with urllib.request.urlopen(req, timeout=8) as response:
            return json.load(response)
    return call


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--pilot-digest")
    parser.add_argument("--state", type=Path)
    args = parser.parse_args()
    api = api_client(args.url, os.environ["MEILI_TASK_OPERATOR_KEY"])
    now = dt.datetime.now(dt.timezone.utc)
    selection = plan(api, now)
    if args.pilot_digest:
        if not args.state or args.pilot_digest != selection["digest"]:
            raise RuntimeError("an independently verified selection and persistent pilot state are required")
        print(json.dumps(execute(api, selection, args.state, now, pilot=True)))
    else:
        print(json.dumps({k: v for k, v in selection.items() if k != "uids"} |
                         {"selected": len(selection["uids"])}))


if __name__ == "__main__":
    main()
