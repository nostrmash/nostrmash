#!/usr/bin/env python3
"""Measure task-history maintenance on new, disposable CI containers."""
import datetime
import json
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from urllib.error import HTTPError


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


def require_missing(url, path, code):
    try:
        request(url, path)
    except HTTPError as error:
        with error:
            if error.code == 404 and json.load(error)["code"] == code:
                return
        raise AssertionError(f"unexpected lookup failure at {path}") from error
    raise AssertionError(f"unexpected retained record at {path}")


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
    data = root / database
    tasks = data / ("tasks" if database == "original" else "db/tasks")
    return dict(tasks=task_count(url), task_fs_bytes=allocated(tasks),
                database_bytes=stats["databaseSize"], used_bytes=stats.get("usedDatabaseSize"),
                fixture_fs_bytes=allocated(root), notes=stats["indexes"]["notes"]["numberOfDocuments"])


def start(root, database, containers, *, snapshot=None, read_only=False):
    args = ["run", "-d", "--pull=never", "-p", "127.0.0.1::7700",
            "--user", f"{os.getuid()}:{os.getgid()}", "--workdir", "/fixture",
            "-e", "HOME=/fixture", "-e", "MEILI_MASTER_KEY=" + KEY, "-e", "MEILI_NO_ANALYTICS=true",
            "-e", "MEILI_MAX_INDEXING_MEMORY=128MiB"]
    if read_only:
        args.append("--read-only")
    if snapshot is None:
        args += ["-v", f"{root}:/fixture", "-v", f"{root / 'scratch'}:/tmp", IMAGE,
                 "meilisearch", "--db-path", f"/fixture/{database}",
                 "--snapshot-dir", "/fixture/snapshots", "--dump-dir", "/fixture/dumps"]
    else:
        # The isolated engine sees only the chosen immutable snapshot and its
        # dedicated output volume. It cannot reach the serving database or
        # overwrite either recovery archive through the container mount.
        target = root / database
        (target / "scratch").mkdir(mode=0o700, parents=True)
        archive = root / "snapshots" / snapshot
        args += ["-v", f"{target}:/fixture", "-v", f"{target / 'scratch'}:/tmp",
                 "-v", f"{archive}:/recovery.snapshot:ro", IMAGE,
                 "meilisearch", "--db-path", "/fixture/db",
                 "--snapshot-dir", "/fixture/snapshots", "--dump-dir", "/fixture/dumps",
                 "--import-snapshot", "/recovery.snapshot"]
    container = docker(*args)
    containers.append(container)
    return container, "http://" + docker("port", container, "7700/tcp")


def run(root, containers, *, sequential):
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
    documents = "/indexes/notes/documents"
    retired = {"id": "retired", "text": "prior generation only", "class": "fixture"}
    accepted = {"id": "accepted", "text": "current generation only", "class": "fixture"}
    wait_task(url, submit(url, documents, [retired]))
    wait_task(url, submit(url, "/snapshots", {}))
    snapshots = root / "snapshots"
    (snapshots / "original.snapshot").rename(snapshots / "prior.snapshot")

    deletion = request(url, documents + "/retired", "DELETE")["taskUid"]
    receipt = wait_task(url, deletion)
    assert receipt["type"] == "documentDeletion"
    assert receipt["details"]["deletedDocuments"] == 1
    wait_task(url, submit(url, documents, [accepted]))
    require_missing(url, documents + "/retired", "document_not_found")
    assert request(url, documents + "/accepted") == accepted
    current_settings = request(url, "/indexes/notes/settings")
    current_count = request(url, "/stats")["indexes"]["notes"]["numberOfDocuments"]
    wait_task(url, submit(url, "/snapshots", {}))

    archive_paths = [snapshots / "prior.snapshot", snapshots / "original.snapshot"]
    checksums = []
    for path in archive_paths:
        with path.open("rb") as source:
            checksums.append(hashlib.file_digest(source, "sha256").hexdigest())
    prior_container, prior = start(root, "prior-restored", containers, snapshot="prior.snapshot")
    wait_ready(prior)
    assert request(prior, documents + "/retired") == retired
    require_missing(prior, documents + "/accepted", "document_not_found")
    require_missing(prior, f"/tasks/{deletion}", "task_not_found")
    result["prior_disk_bytes"] = allocated(root / "prior-restored")
    if sequential:
        docker("rm", "-f", prior_container)
        containers.remove(prior_container)
        shutil.rmtree(root / "prior-restored")

    _, recovered = start(root, "restored", containers, snapshot="original.snapshot")
    wait_ready(recovered)
    assert request(recovered, "/indexes/notes/search", "POST", search)["hits"] == hits
    assert request(recovered, "/indexes/notes/settings") == current_settings
    assert request(recovered, f"/tasks/{failed_uid}")["status"] == "failed"
    assert request(recovered, f"/tasks/{deletion}") == receipt
    assert request(recovered, documents + "/accepted") == accepted
    require_missing(recovered, documents + "/retired", "document_not_found")
    result["restored"] = measure(recovered, root, "restored")
    assert result["restored"]["notes"] == current_count
    for path, digest in zip(archive_paths, checksums):
        with path.open("rb") as source:
            assert hashlib.file_digest(source, "sha256").hexdigest() == digest
    result["stock_at_restore"] = {
        "archives_bytes": allocated(snapshots), "restore_target_bytes": allocated(root / "restored"),
        "source_bytes": allocated(root / "original"), "combined_bytes": allocated(root),
    }
    result["current_generation_proof"] = dict(prior_document_stale=True, archives_unchanged=True,
                                                deletion_receipt_preserved=True,
                                                post_snapshot_addition_preserved=True)
    refill()
    result["after_refill"] = measure(url, root, "original")
    assert request(url, "/indexes/notes/search", "POST", search)["hits"] == hits
    return result


def rehearse(*, sequential):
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
            result = run(root, containers, sequential=sequential)
            result["sampled_peak_fixture_bytes"] = max(peak, allocated(root))
            return result
        except (RuntimeError, ValueError, OSError, AssertionError, subprocess.SubprocessError):
            for container in containers:
                subprocess.run(["docker", "logs", "--tail", "30", container], check=False, timeout=10)
            raise
        finally:
            done.set()
            thread.join()
            for container in reversed(containers):
                docker("rm", "-f", container)


def main():
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise RuntimeError("Use the disposable hosted rehearsal")
    simultaneous = rehearse(sequential=False)
    sequential = rehearse(sequential=True)
    assert sequential["current_generation_proof"] == simultaneous["current_generation_proof"]
    assert sequential["stock_at_restore"]["combined_bytes"] < simultaneous["stock_at_restore"]["combined_bytes"]
    print(json.dumps({"simultaneous_restore": simultaneous, "sequential_restore": sequential}, indent=2))


if __name__ == "__main__":
    main()
