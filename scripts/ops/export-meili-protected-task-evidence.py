#!/usr/bin/env python3
"""Archive a bounded, redacted receipt inventory using Meilisearch GET APIs."""

import argparse
from collections import Counter
import datetime
import hashlib
import json
import os
from pathlib import Path
import tempfile
import urllib.parse
import urllib.request


VERSION = "1.56.0"
CONTROL_TYPES = (
    "taskCancelation", "taskDeletion", "snapshotCreation", "dumpCreation",
    "indexCreation", "indexUpdate", "indexDeletion", "indexSwap",
)
MAX_TASKS = 2_000
PAGE_SIZE = 100
AUTOMATIC_CLEANUP_THRESHOLD = 1_000_000
AUTOMATIC_FINISHED_BATCH = 100_000
FINISHED = {"succeeded", "failed", "canceled"}


class RejectRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise RuntimeError("Meilisearch evidence request redirected")


def request_api(base, key):
    parsed = urllib.parse.urlsplit(base)
    if (parsed.scheme not in {"http", "https"} or not parsed.hostname
            or parsed.username or parsed.password or parsed.query or parsed.fragment
            or parsed.path not in {"", "/"}):
        raise ValueError("use a Meilisearch origin without credentials or a path")
    if parsed.scheme == "http" and parsed.hostname not in {"127.0.0.1", "::1", "localhost"}:
        raise ValueError("use HTTPS outside the local namespace")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), RejectRedirects())

    def get(endpoint, query=None):
        url = base.rstrip("/") + endpoint
        if query:
            url += "?" + urllib.parse.urlencode(query)
        req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key}, method="GET")
        with opener.open(req, timeout=4) as response:
            payload = response.read(2_000_001)
        if len(payload) > 2_000_000:
            raise RuntimeError("Meilisearch evidence response exceeded the size bound")
        return json.loads(payload)

    return get


def inventory(get, filters, watermark):
    selected, seen_cursor = {}, set()
    offset = None
    matching = None
    for _ in range((MAX_TASKS + PAGE_SIZE - 1) // PAGE_SIZE):
        query = {"limit": PAGE_SIZE, **filters}
        if offset is not None:
            query["from"] = offset
        page = get("/tasks", query)
        total = page["total"]
        if matching is None:
            matching = total
        elif total != matching:
            raise RuntimeError("protected task inventory changed during capture")
        if matching > MAX_TASKS:
            raise RuntimeError("protected task inventory exceeds the bounded capture")
        for task in page["results"]:
            uid = task["uid"]
            if type(uid) is not int or uid < 0 or uid in selected or uid > watermark:
                raise RuntimeError("protected task inventory returned an unexpected UID")
            selected[uid] = {
                "uid": uid, "status": task["status"], "type": task["type"],
                "index_uid": task.get("indexUid"),
                "batch_uid": task.get("batchUid"), "canceled_by": task.get("canceledBy"),
                "enqueued_at": task.get("enqueuedAt"), "finished_at": task.get("finishedAt"),
                "error_code": (task.get("error") or {}).get("code"),
            }
        offset = page.get("next")
        if offset is None:
            if len(selected) != matching:
                raise RuntimeError("protected task inventory count does not reconcile")
            return selected
        if type(offset) is not int or offset < 0 or offset in seen_cursor:
            raise RuntimeError("protected task cursor repeated or was invalid")
        seen_cursor.add(offset)
    raise RuntimeError("protected task inventory did not converge")


def capture(get, now):
    version = get("/version")
    if version["pkgVersion"] != VERSION:
        raise RuntimeError("engine version differs from the verified task API")
    latest = get("/tasks", {"limit": 1})
    high_uid = latest["results"][0]["uid"] if latest["results"] else -1
    failures = inventory(get, {"statuses": "failed,canceled"}, high_uid)
    controls = inventory(get, {"types": ",".join(CONTROL_TYPES)}, high_uid)
    successful_settings = get("/tasks", {"types": "settingsUpdate", "statuses": "succeeded", "limit": 1})
    if any(item["status"] not in {"failed", "canceled"} for item in failures.values()):
        raise RuntimeError("failure filter returned an unexpected status")
    if any(item["type"] not in CONTROL_TYPES for item in controls.values()):
        raise RuntimeError("control filter returned an unexpected type")
    for uid in failures.keys() & controls.keys():
        if failures[uid] != controls[uid]:
            raise RuntimeError("protected task changed between reads")
    summary = get("/tasks", {"limit": 1})
    if summary["total"] != latest["total"] or summary["results"] != latest["results"]:
        raise RuntimeError("task queue changed during capture; retry a quiet sample")
    return {
        "captured_at": now.isoformat(), "version": VERSION,
        "total_tasks": latest["total"], "high_uid": high_uid,
        "failed_or_canceled_count": len(failures), "control_task_count": len(controls),
        "successful_settings_count": successful_settings["total"],
        "protected": sorted((failures | controls).values(), key=lambda t: t["uid"]),
    }


def cleanup_exposure(get, report):
    """Bound the first native scheduler batch without paging 100,000 tasks."""
    pending = get("/tasks", {"statuses": "enqueued,processing", "limit": 1})["total"]
    latest = get("/tasks", {"limit": 1})
    high = latest["results"][0]["uid"] if latest["results"] else -1
    count = report["total_tasks"]
    if latest["total"] != count or high != report["high_uid"] or not 0 <= pending <= count <= high + 1:
        raise RuntimeError("task stock changed before cleanup exposure could be measured")
    finished = count - pending
    missing_uids = high + 1 - count
    protected = [item for item in report["protected"] if item["status"] in FINISHED]
    if finished < AUTOMATIC_FINISHED_BATCH:
        # Every currently finished task would be selected if cleanup ran now.
        definite = possible = len(protected)
    else:
        lower_uid = AUTOMATIC_FINISHED_BATCH - 1
        upper_uid = lower_uid + missing_uids + pending
        definite = sum(item["uid"] <= lower_uid for item in protected)
        possible = sum(item["uid"] <= upper_uid for item in protected)
    return {
        "tasks_to_cleanup_threshold": max(0, AUTOMATIC_CLEANUP_THRESHOLD - count),
        "currently_finished_tasks": finished,
        "protected_finished_candidates_lower": definite,
        "protected_finished_candidates_upper": possible,
    }


def publish(path, payload):
    """Use a private temporary file and publish without replacing prior proof."""
    path = Path(path)
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="wb") as file:
        file.write(payload)
        file.flush()
        os.fsync(file.fileno())
        os.link(file.name, path)
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="Serving Meilisearch origin")
    output = parser.add_mutually_exclusive_group(required=True)
    output.add_argument("--output", help="New path in the existing protected operator evidence store")
    output.add_argument("--cleanup-exposure", action="store_true", help="Report aggregate native scheduler exposure without writing an archive")
    args = parser.parse_args()
    key = os.environ.get("MEILI_ADMIN_API_KEY")
    if not key:
        parser.error("MEILI_ADMIN_API_KEY is required")
    get = request_api(args.url, key)
    evidence = capture(get, datetime.datetime.now(datetime.timezone.utc))
    if args.cleanup_exposure:
        print(json.dumps({"total_tasks": evidence["total_tasks"], "protected_count": len(evidence["protected"]),
                          **cleanup_exposure(get, evidence)}, sort_keys=True))
        return
    raw = json.dumps(evidence, sort_keys=True, separators=(",", ":")).encode() + b"\n"
    publish(args.output, raw)
    groups = Counter((item["status"], item["type"], item["error_code"]) for item in evidence["protected"])
    print(json.dumps({
        "evidence_sha256": hashlib.sha256(raw).hexdigest(),
        "total_tasks": evidence["total_tasks"],
        "successful_settings_count": evidence["successful_settings_count"],
        "protected_count": len(evidence["protected"]),
        "groups": [{"status": k[0], "type": k[1], "code": k[2], "count": n}
                   for k, n in sorted(groups.items(), key=lambda pair: str(pair[0]))],
    }))


if __name__ == "__main__":
    main()
