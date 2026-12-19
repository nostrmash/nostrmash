#!/usr/bin/env python3
"""Compare hosted search recovery with bounded, private serving observations."""

import argparse
import hashlib
import json
from pathlib import Path
import runpy
import subprocess
import urllib.parse


SCRIPTS = Path(__file__).resolve().parent
FENCE = runpy.run_path(str(SCRIPTS / "fence-meili-recovery-deployments.py"))
LIVE_DOCUMENT_FIELDS = {"documents": {"freshness"}, "profiles": {"metadata_created_at", "metadata_event_id"}}
TASK_TAIL_LIMIT = 24
TASK_EVIDENCE_BYTES = 512 * 1024
TASK_EVIDENCE_LIMIT = 2_000
EXPORT_FIELDS = {"index_uid": "indexUid", "batch_uid": "batchUid", "canceled_by": "canceledBy",
                 "enqueued_at": "enqueuedAt", "finished_at": "finishedAt", "error_code": "errorCode"}


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def watch(container, path, **query):
    if query:
        path += "?" + urllib.parse.urlencode(query)
    args = ["docker", "exec", container, "sh", "-c",
            'exec busybox wget -T 6 -qO- --header="Authorization: Bearer $MEILI_MASTER_KEY" "http://127.0.0.1:7700$1"',
            "recovery-verification", path]
    result = subprocess.check_output(args, timeout=9)
    if len(result) > 2_000_000:
        raise ValueError("a bounded search response exceeded inspection allowance")
    return json.loads(result)


def task_fields(task):
    fields = ("uid", "batchUid", "canceledBy", "type", "status", "indexUid", "enqueuedAt", "finishedAt")
    return {**{field: task.get(field) for field in fields}, "errorCode": (task.get("error") or {}).get("code")}


def bounded_evidence(path):
    with path.open("rb") as source:
        raw = source.read(TASK_EVIDENCE_BYTES + 1)
    if len(raw) > TASK_EVIDENCE_BYTES:
        raise ValueError("protected task manifest exceeds the read limit")
    return json.loads(raw)


def task_digests(container, file, current_file=None):
    original = bounded_evidence(file)["records"]
    tasks = {record["uid"]: record for record in original}
    if len(original) != 57 or len(tasks) != 57:
        raise ValueError("expected the complete original 57-task evidence inventory")
    if current_file is not None:
        current = bounded_evidence(current_file)
        records = current["protected"]
        if current["version"] != "1.56.0" or not 1 <= len(records) <= TASK_EVIDENCE_LIMIT:
            raise ValueError("additional evidence exceeds the qualified version or size")
        seen = set()
        for record in records:
            uid = record["uid"]
            if type(uid) is not int or not 0 <= uid <= current["high_uid"] or uid in seen:
                raise ValueError("additional evidence contains an invalid task ID")
            seen.add(uid)
            canonical = {key: record[key] for key in ("uid", "status", "type")}
            canonical.update({key: record[name] for name, key in EXPORT_FIELDS.items()})
            if uid in tasks and tasks[uid] != canonical:
                raise ValueError("original and current protected task evidence disagree")
            tasks[uid] = canonical
    if len(tasks) > TASK_EVIDENCE_LIMIT:
        raise ValueError("combined protected task evidence exceeds the checked limit")
    result = {}
    for uid, record in sorted(tasks.items()):
        live = watch(container, f"/tasks/{uid}")
        if task_fields(live) != record:
            raise ValueError("an existing protected task no longer matches preserved evidence")
        result[str(uid)] = digest(live)
    return result


def inventory(container):
    indexes = watch(container, "/indexes", limit=8)
    if not 0 < indexes["total"] <= 8 or indexes["total"] != len(indexes["results"]):
        raise ValueError("unexpected search index inventory")
    result = {}
    for index in indexes["results"]:
        name, primary = index["uid"], index["primaryKey"]
        endpoint = "/indexes/" + urllib.parse.quote(name, safe="")
        documents = watch(container, endpoint + "/documents", limit=5)["results"]
        search = watch(container, endpoint + "/search", q="nostr", limit=5)
        stats = watch(container, endpoint + "/stats")
        result[name] = {"index": digest(index), "settings": digest(watch(container, endpoint + "/settings")),
                        "document_count": stats["numberOfDocuments"],
                        "documents": {str(row[primary]): digest(row) for row in documents},
                        "representative_search_ids": [str(row[primary]) for row in search["hits"]]}
    return result


def verify_task_cut(restored, serving, snapshot_uid):
    snapshot = watch(serving, f"/tasks/{snapshot_uid}")
    if snapshot.get("type") != "snapshotCreation" or snapshot.get("status") != "succeeded":
        raise ValueError("the requested serving snapshot task did not succeed")
    before_cut = watch(serving, "/tasks", limit=TASK_TAIL_LIMIT, **{"from": snapshot_uid - 1})["results"]
    recovered = watch(restored, "/tasks", limit=TASK_TAIL_LIMIT)["results"]
    if not recovered or recovered != before_cut or recovered[0]["uid"] >= snapshot_uid:
        raise ValueError("restored task tail differs from the native snapshot cut")
    return len(recovered)


def compare(container, baseline, serving=None, snapshot_uid=None):
    actual = inventory(container)
    if actual.keys() != baseline["indexes"].keys():
        raise ValueError("restored index inventory differs")
    documents, matching_search_hits, counts = 0, 0, {}
    cut_tasks = verify_task_cut(container, serving, snapshot_uid) if serving else 0
    verified_live_changes = {}
    for name, old in baseline["indexes"].items():
        current = actual[name]
        if old["settings"] != current["settings"]:
            raise ValueError("restored index settings differ")
        counts[name] = current["document_count"]
        endpoint = "/indexes/" + urllib.parse.quote(name, safe="") + "/documents/"
        for uid, expected in old["documents"].items():
            path = endpoint + urllib.parse.quote(uid, safe="")
            row = watch(container, path)
            if digest(row) == expected:
                documents += 1
                continue
            allowed = LIVE_DOCUMENT_FIELDS.get(name)
            if not serving or not allowed:
                raise ValueError("a restored exact document differs from the pre-capture reference")
            live = watch(serving, path)
            # Compare document presence as well as values. Only the derived
            # freshness and metadata-version fields may be different.
            if {k: v for k, v in row.items() if k not in allowed} != {k: v for k, v in live.items() if k not in allowed}:
                raise ValueError("a restored document differs in a field that must match")
            verified_live_changes[name] = verified_live_changes.get(name, 0) + 1
        expected_hits = set(old["representative_search_ids"])
        present_hits = set(current["representative_search_ids"])
        if expected_hits and not expected_hits & present_hits:
            raise ValueError("representative search has no recovered reference results")
        matching_search_hits += len(expected_hits & present_hits)
    for uid, expected in baseline["protected_tasks"].items():
        if digest(watch(container, f"/tasks/{uid}")) != expected:
            raise ValueError("an exact protected task receipt differs")
    return {"indexes": sorted(actual), "restored_document_counts": counts,
            "exact_documents_verified": documents, "matching_search_hits": matching_search_hits,
            "live_document_comparisons": verified_live_changes, "snapshot_prefix_tasks_verified": cut_tasks,
            "exact_protected_tasks_verified": len(baseline["protected_tasks"])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("record", "compare"))
    parser.add_argument("container")
    parser.add_argument("baseline", type=Path)
    parser.add_argument("--task-evidence", type=Path)
    parser.add_argument("--current-task-evidence", type=Path, help="verify the current bounded export in addition to the original inventory")
    parser.add_argument("--serving", help="compare changed documents to the serving engine at a verified snapshot cut")
    parser.add_argument("--snapshot-task", type=int, help="exact succeeded snapshot UID on the serving engine")
    args = parser.parse_args()
    if args.serving or args.snapshot_task is not None:
        if (args.action != "compare" or not args.serving or args.serving == args.container or
                not args.snapshot_task or args.snapshot_task < 1):
            parser.error("comparison needs a distinct serving container and a positive snapshot UID")
    if args.action == "compare" and (args.task_evidence or args.current_task_evidence):
        parser.error("comparison uses the task evidence already sealed in the baseline")
    if args.baseline.parent.stat().st_mode & 0o077:
        parser.error("a private on-host verification directory is required")
    try:
        if args.action == "record":
            if not args.task_evidence or args.baseline.exists():
                raise ValueError("recording requires the original protected-task manifest and an empty reference path")
            tasks = task_digests(args.container, args.task_evidence, args.current_task_evidence)
            indexes = inventory(args.container)
            FENCE["save"](args.baseline, {"protected_tasks": tasks, "indexes": indexes})
            result = {"protected_tasks": len(tasks), "indexes": sorted(indexes),
                      "document_counts": {key: value["document_count"] for key, value in indexes.items()}}
        else:
            result = compare(args.container, json.loads(args.baseline.read_text()), args.serving, args.snapshot_task)
    except (OSError, KeyError, ValueError, subprocess.SubprocessError) as error:
        reason = str(error) if type(error) is ValueError else type(error).__name__
        parser.exit(1, f"search recovery verification requires investigation ({reason})\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
