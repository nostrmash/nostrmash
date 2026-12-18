#!/usr/bin/env python3
"""Pair the current search cadence and a profile-only trial on a bounded mark trace."""
from collections import defaultdict
import json
import os
from pathlib import Path
import runpy
import tempfile
import time
from urllib.error import HTTPError

fixture = runpy.run_path(str(Path(__file__).with_name("rehearse-meili-task-history.py")))
# Anonymous one-second samples on 17 December 2026. Marks processed between
# samples may be absent. Preserve the observed timing rather than infer a rate.
MARK_TRACE = [(37, 2, 0), (38, 1, 0), (39, 1, 0), (40, 1, 1),
              (42, 1, 0), (43, 1, 0), (45, 1, 0), (47, 1, 0), (50, 0, 1),
              (51, 1, 0), (53, 2, 0), (54, 1, 0), (57, 1, 0), (58, 1, 0),
              (61, 1, 0), (62, 1, 0), (64, 1, 0), (65, 2, 0), (66, 0, 1),
              (78, 1, 0), (84, 1, 0), (85, 1, 0), (86, 2, 0), (87, 3, 0), (88, 2, 0)]
BATCH_SIZE = 40


def schedule(profile_interval, marks, phase):
    due = defaultdict(list)
    for stamped in marks:
        due[stamped[0]].append(stamped)
    pending = {"profiles": {}, "notes": {}}
    batches = []
    for second in range(max(due) + 2 * profile_interval + 1):
        for _, lane, doc_id in due[second]:
            pending[lane][doc_id] = second
        for lane, interval in (("notes", 10), ("profiles", profile_interval)):
            queue = pending[lane]
            while len(queue) >= BATCH_SIZE or (queue and (second + phase) % interval == 0):
                batch = list(queue.items())[:BATCH_SIZE]
                batches.append((second, lane, batch))
                for doc_id, _ in batch:
                    del queue[doc_id]
    assert not any(pending.values())
    return batches


def percentile(values, numerator):
    values = sorted(values)
    return values[(len(values) * numerator + 99) // 100 - 1] if values else 0


def exercise(root, interval, marks, containers):
    docker = fixture["docker"]
    request = fixture["request"]
    wait_task = fixture["wait_task"]
    container, url = fixture["start"](root, f"trial-{interval}", containers)
    fixture["wait_ready"](url)

    def send(path, docs):
        return request(url, path, "POST", docs)["taskUid"]

    for lane in ("profiles", "notes"):
        wait_task(url, send("/indexes", {"uid": lane, "primaryKey": "id"}))
    cpu = lambda: int(docker("exec", container, "cat", "/sys/fs/cgroup/cpu.stat").split()[1])
    cpu_start = cpu()
    latencies, search_ms = [], []
    batches = schedule(interval, marks, phase=0)
    for second, lane, batch in batches:
        start = time.monotonic()
        wait_task(url, send(f"/indexes/{lane}/documents",
                            [{"id": uid, "marker": "needle", "revision": stamped} for uid, stamped in batch]))
        latencies.append(round((time.monotonic() - start) * 1000, 2))
        start = time.monotonic()
        assert request(url, f"/indexes/{lane}/search", "POST", {"q": "needle", "limit": 1})["hits"]
        search_ms.append(round((time.monotonic() - start) * 1000, 2))
    stats = request(url, "/stats")
    result = {"interval": interval, "task_p95_ms": percentile(latencies, 95),
              "search_p95_ms": percentile(search_ms, 95), "meili_cpu_usec": cpu() - cpu_start,
              "allocation_bytes": fixture["allocated"](root / f"trial-{interval}"),
              "logical_database_bytes": stats["databaseSize"]}
    for lane in ("profiles", "notes"):
        own = [(second, batch) for second, target, batch in batches if lane == target]
        docs = sum(len(batch) for _, batch in own)
        result[lane] = {"tasks": len(own), "documents": docs,
                        "tasks_per_document": len(own) / docs}
    # A full profile batch must run before either timer. A re-mark must survive
    # a failed companion task, and retrying an already applied update is safe.
    full = [(3, "profiles", f"burst-{i}") for i in range(BATCH_SIZE)]
    assert schedule(interval, full, phase=0)[0][0] == 3
    assert schedule(interval, [(1, "profiles", "repair"), (2, "profiles", "repair")], 0)[0][2] == [("repair", 2)]
    valid = {"id": "repair", "revision": 1}
    wait_task(url, send("/indexes/profiles/documents", [valid]))
    failed = send("/indexes/profiles/documents", [{"marker": "no primary key"}])
    wait_task(url, failed, "failed")
    valid["revision"] = 2
    for _ in range(2):
        wait_task(url, send("/indexes/profiles/documents", [valid]))
    assert request(url, "/indexes/profiles/documents/repair")["revision"] == 2
    try:
        request(url, "/indexes/notes/documents/repair")
    except HTTPError as err:
        assert err.code == 404
    else:
        raise AssertionError("profile retry wrote to the notes index")
    return result


def main():
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise RuntimeError("Use the disposable hosted rehearsal")
    marks = [(second, lane, f"{lane}-{second}-{i}") for second, profiles, notes in MARK_TRACE
             for lane, count in (("profiles", profiles), ("notes", notes)) for i in range(count)]
    containers = []
    with tempfile.TemporaryDirectory(prefix="nm-meili-cadence-") as directory:
        root = Path(directory)
        (root / "scratch").mkdir()
        try:
            control, trial = [exercise(root, interval, marks, containers) for interval in (10, 20)]
            for phase in range(20):
                baseline = schedule(10, marks, phase)
                candidate = schedule(20, marks, phase)
                assert [b for b in baseline if b[1] == "notes"] == [b for b in candidate if b[1] == "notes"]
            for result in (control, trial):
                lag = [second - marked for phase in range(20)
                       for second, lane, batch in schedule(result["interval"], marks, phase)
                       if lane == "profiles" for _, marked in batch]
                result.update(profile_wait_p95_s=percentile(lag, 95), profile_wait_p99_s=percentile(lag, 99),
                              profile_wait_max_s=max(lag))
            print("MEILI_CADENCE", json.dumps([control, trial]))
        finally:
            for container in reversed(containers):
                fixture["docker"]("rm", "-f", container)


if __name__ == "__main__":
    main()
