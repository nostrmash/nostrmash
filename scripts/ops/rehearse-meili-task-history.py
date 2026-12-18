#!/usr/bin/env python3
"""Measure task-history maintenance on new, disposable CI containers."""
import datetime
import json
import os
import runpy
from pathlib import Path
import subprocess
import tempfile
import threading
import time
import urllib.parse
import urllib.request


IMAGE = ("mirror.gcr.io/getmeili/meilisearch:v1.56.0@"
         "sha256:1f578fa865f8251894b3bf38d6668d6209a3f451f8f65ab953e129d4c1db5ef4")
KEY = "disposable-meili-task-history-ci"


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=60).strip()


def request(url, path, method="GET", body=None, query=None):
    if query:
        path += "?" + urllib.parse.urlencode(query)
    req = urllib.request.Request(url + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                headers={"Authorization": "Bearer " + KEY, "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as response:
        return json.load(response)


def wait_until(read, done):
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        status = read()
        if done(status):
            return status
        time.sleep(.025)
    raise RuntimeError("fixture did not settle")


def wait_ready(url):
    def health():
        try:
            return request(url, "/health").get("status")
        except OSError:
            return None
    wait_until(health, lambda x: x == "available")
    assert request(url, "/version")["pkgVersion"] == "1.56.0"


def wait_task(url, uid, expected="succeeded"):
    task = wait_until(lambda: request(url, f"/tasks/{uid}"),
                      lambda t: t["status"] in ("succeeded", "failed", "canceled"))
    if task["status"] != expected:
        raise AssertionError(task)
    return task


def allocated(path):
    total = 0
    for p in path.rglob("*"):
        try:
            if p.is_file():
                total += p.stat().st_blocks * 512
        except FileNotFoundError:
            continue
    return total


def task_count(url):
    return request(url, "/tasks", query={"limit": 1})["total"]


def measure(url, root, database):
    stats = request(url, "/stats")
    return dict(tasks=task_count(url), task_fs_bytes=allocated(root / database / "tasks"),
                database_bytes=stats["databaseSize"], used_bytes=stats.get("usedDatabaseSize"),
                fixture_fs_bytes=allocated(root), notes=stats["indexes"]["notes"]["numberOfDocuments"])


def start(root, database, containers, *, restore=False):
    args = ["run", "-d", "--pull=never", "-p", "127.0.0.1::7700",
            "--user", f"{os.getuid()}:{os.getgid()}", "--workdir", "/fixture",
            "-e", "HOME=/fixture", "-e", "MEILI_MASTER_KEY=" + KEY, "-e", "MEILI_NO_ANALYTICS=true",
            "-e", "MEILI_MAX_INDEXING_MEMORY=128MiB",
            "-v", str(root) + ":/fixture", "-v", str(root / "scratch") + ":/tmp", IMAGE,
            "meilisearch", "--db-path", "/fixture/" + database, "--snapshot-dir", "/fixture/snapshots", "--dump-dir", "/fixture/dumps"]
    if restore:
        args += ["--import-snapshot", "/fixture/snapshots/original.snapshot"]
    container = docker(*args)
    containers.append(container)
    return container, "http://" + docker("port", container, "7700/tcp")


def run(root, containers):
    def submit(url, path, body):
        return request(url, path, "POST", body)["taskUid"]

    container, url = start(root, "original", containers)
    wait_ready(url)
    wait_task(url, submit(url, "/indexes", {"uid": "notes", "primaryKey": "id"}))
    settings = {"searchableAttributes": ["text"], "filterableAttributes": ["class"]}
    change = request(url, "/indexes/notes/settings", "PATCH", settings)
    wait_task(url, change["taskUid"])
    wait_task(url, submit(url, "/indexes", {"uid": "notes", "primaryKey": "id"}), "failed")
    failed_uid = request(url, "/tasks", query={"statuses": "failed", "limit": 1})["results"][0]["uid"]

    def refill():
        for offset in range(0, 384, 24):
            uids = [submit(url, "/indexes/notes/documents", [{"id": i, "text": "needle content", "class": "fixed"}])
                    for i in range(offset, offset + 24)]
            for uid in uids:
                wait_task(url, uid)

    refill()
    cutoff = datetime.datetime.now(datetime.timezone.utc).isoformat()
    result = {"before": measure(url, root, "original")}
    busy_docs = [{"id": f"busy-{i}", "text": f"extra synthetic content marker {i}", "class": "busy"} for i in range(4_000)]
    pending = submit(url, "/indexes/notes/documents", busy_docs)
    pending_status = request(url, f"/tasks/{pending}")["status"]
    assert pending_status in ("enqueued", "processing"), pending_status
    cleanup = request(url, "/tasks", "DELETE", query={
        "statuses": "succeeded", "types": "documentAdditionOrUpdate", "beforeFinishedAt": cutoff})
    deleted = wait_task(url, cleanup["taskUid"])
    assert deleted["details"]["deletedTasks"] == 384, deleted
    assert wait_task(url, failed_uid, "failed")["uid"] == failed_uid
    wait_task(url, pending)
    result["after"] = measure(url, root, "original")

    docker("restart", "-t", "5", container)
    url = "http://" + docker("port", container, "7700/tcp")
    wait_ready(url)
    assert request(url, f"/tasks/{pending}")["status"] == "succeeded"
    assert request(url, f"/tasks/{failed_uid}")["status"] == "failed"
    search = {"q": "needle", "filter": 'class = "fixed"', "limit": 5}
    hits = request(url, "/indexes/notes/search", "POST", search)["hits"]
    assert len(hits) == 5
    wait_task(url, submit(url, "/snapshots", {}))
    _, recovered = start(root, "restored", containers, restore=True)
    wait_ready(recovered)
    assert request(recovered, "/indexes/notes/search", "POST", search)["hits"] == hits
    assert request(recovered, f"/tasks/{failed_uid}")["status"] == "failed"
    result["restored"] = measure(recovered, root, "restored")
    refill()
    result["after_refill"] = measure(url, root, "original")
    assert request(url, "/indexes/notes/search", "POST", search)["hits"] == hits

    operator = runpy.run_path(str(Path(__file__).with_name("meili-task-history.py")))
    api = operator["api_client"](url, KEY)
    future_clock = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=15)
    selection = operator["plan"](api, future_clock)
    state = root / "operator.json"
    assert len(selection["uids"]) == 385  # 384 refill tasks and the earlier busy add
    result["exact_pilot"] = operator["execute"](api, selection, state, future_clock, pilot=True)
    assert request(url, "/indexes/notes/search", "POST", search)["hits"] == hits
    assert wait_task(url, failed_uid, "failed")["uid"] == failed_uid
    assert result["exact_pilot"]["deleted"] == len(selection["uids"])
    result["after_exact_pilot"] = measure(url, root, "original")
    return result


def main():
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise RuntimeError("Use the disposable hosted rehearsal")
    with tempfile.TemporaryDirectory(prefix="nm-meili-history-") as tmp:
        root = Path(tmp)
        (root / "scratch").mkdir()
        done = threading.Event()
        containers = []
        peak = 0

        def sample():
            nonlocal peak
            while not done.is_set():
                peak = max(peak, allocated(root))
                done.wait(.05)

        thread = threading.Thread(target=sample)
        thread.start()
        try:
            result = run(root, containers)
            result["sampled_peak_fixture_bytes"] = peak
            print(json.dumps(result, indent=2))
        except (RuntimeError, ValueError, OSError, AssertionError, subprocess.SubprocessError):
            for container in containers:
                subprocess.run(["docker", "logs", "--tail", "30", container], check=False, timeout=10)
            raise
        finally:
            done.set()
            thread.join()
            for container in reversed(containers):
                docker("rm", "-f", container)


if __name__ == "__main__":
    main()
