#!/usr/bin/env python3
"""Submit one bounded Meilisearch snapshot and reconcile uncertain delivery."""

import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import ipaddress
import json
from pathlib import Path
import runpy
import shutil
import urllib.parse
import urllib.request


SCRIPTS = Path(__file__).resolve().parent
BOUNDARY = runpy.run_path(str(SCRIPTS / "verify-meili-recovery-bounds.py"))
FENCE = runpy.run_path(str(SCRIPTS / "fence-meili-recovery-deployments.py"))
TERMINAL = frozenset(("succeeded", "failed", "canceled"))


def require_lease(path, now):
    info = path.stat()
    if info.st_size > 8192:
        raise ValueError("unexpected lease receipt size")
    lease = json.loads(path.read_text())
    age = now - datetime.fromisoformat(lease["observed_at"])
    if lease["allow"] is not True or not timedelta(0) <= age < timedelta(seconds=15):
        raise ValueError("native snapshot requires a fresh allowing lease")


class Search:
    def __init__(self, container, network):
        observed = FENCE["inspect"](container)
        ip = ipaddress.IPv4Address(observed["NetworkSettings"]["Networks"][network]["IPAddress"])
        if ip.is_loopback or ip.is_link_local or not ip.is_private:
            raise ValueError("search task control must use the existing private Docker bridge")
        self.key, = [item.split("=", 1)[1] for item in observed["Config"]["Env"] if item.startswith("MEILI_MASTER_KEY=")]
        if not self.key:
            raise ValueError("exact engine has no authenticated local control credential")
        self.url = f"http://{ip}:7700"
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    def request(self, path, *, post=False, **query):
        if query:
            path += "?" + urllib.parse.urlencode(query)
        headers = {"Authorization": "Bearer " + self.key}
        if post:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(self.url + path, data=b"{}" if post else None, headers=headers,
                                     method="POST" if post else "GET")
        with self.opener.open(req, timeout=8) as response:
            data = response.read(65537)
        if len(data) > 65536:
            raise ValueError("search task response exceeded the evidence limit")
        return json.loads(data)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def submit_once(search, state, deadline, prepare):
    if state.exists():
        raise ValueError("a prior request may already have reached the engine; reconcile its receipt")
    pending = search.request("/tasks", statuses="enqueued,processing", types="snapshotCreation", limit=1)
    if pending["total"] != 0:
        raise ValueError("another snapshot operation is already pending")
    recent = search.request("/tasks", limit=1)
    baseline = recent["results"][0]["uid"] if recent["results"] else -1
    receipt = {"status": "dispatching", "baseline_uid": baseline, "deadline": deadline.isoformat()}
    FENCE["save"](state, receipt)
    prepare()
    # Once this request may have been delivered there is no second POST.
    submitted = search.request("/snapshots", post=True)
    uid = submitted["taskUid"]
    if type(uid) is not int or uid <= baseline:
        raise ValueError("snapshot acknowledgement has an invalid task ID")
    receipt["uid"] = uid
    receipt["status"] = "submitted"
    FENCE["save"](state, receipt)
    return receipt


def observe(search, state):
    receipt = json.loads(state.read_text())
    if receipt["status"] in TERMINAL:
        return receipt
    uid = receipt.get("uid")
    if uid is None:
        recent = search.request("/tasks", types="snapshotCreation", limit=2)
        above = [task for task in recent["results"] if task["uid"] > receipt["baseline_uid"]]
        if len(above) != 1:
            return receipt  # Keep the fence and scratch funding charged.
        uid = above[0]["uid"]
    task = search.request(f"/tasks/{uid}")
    if task["uid"] != uid or task["type"] != "snapshotCreation" or task["status"] not in TERMINAL | {"enqueued", "processing"}:
        raise ValueError("task identity or disposition could not be confirmed")
    receipt.update(uid=uid, status=task["status"])
    FENCE["save"](state, receipt)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("submit", "observe"))
    parser.add_argument("directory", type=Path, help="private on-host recovery directory")
    parser.add_argument("--container", required=True, help="full ID of the bounded search container")
    parser.add_argument("--image-id", required=True)
    parser.add_argument("--network", required=True)
    parser.add_argument("--lease", type=Path, required=True)
    parser.add_argument("--deadline", type=datetime.fromisoformat, required=True)
    parser.add_argument("--capture-bytes", type=int, default=5_200_000_000)
    parser.add_argument("--archive-bytes", type=int, default=5_300_000_000)
    parser.add_argument("--reserve-bytes", type=int, default=100_000_000_000)
    args = parser.parse_args()

    root = args.directory
    now = datetime.now(timezone.utc)
    if root != root.resolve(strict=True) or not root.is_dir() or root.stat().st_mode & 0o077:
        parser.error("a private canonical host recovery directory is required")
    if args.deadline.utcoffset() is None or args.deadline - now > timedelta(hours=6):
        parser.error("use the approved six-hour activation deadline, with a timezone")
    if min(args.capture_bytes, args.archive_bytes) <= 0 or args.capture_bytes + args.archive_bytes > 10_500_000_000:
        parser.error("the search recovery filesystem dimensions exceed their funded bounds")
    if args.reserve_bytes < 100_000_000_000:
        parser.error("physical reserve must remain at or above 100 GB")

    capture, archive = root / "capture", root / "archive"
    receipt = root / "native-task.json"

    def prepare():
        if FENCE["verify"](root / "deployment-fence.json")["stage"] != "fenced":
            raise ValueError("confirmed deployment exclusion is required")
        first = BOUNDARY["check_volume"](capture, root / "capture.ext4", args.capture_bytes)
        second = BOUNDARY["check_volume"](archive, root / "archive.ext4", args.archive_bytes)
        if first["device"] == second["device"] or first["inode"] == second["inode"]:
            raise ValueError("native scratch and archive cannot share a recovery device")
        if first["charged_bytes"] + second["charged_bytes"] > 10_650_000_000:
            raise ValueError("physical capture and archive charge exceeds the funding bound")
        BOUNDARY["check_container"](args.container, args.image_id, capture, archive)
        if any(path.name.endswith(".snapshot") for path in archive.iterdir()):
            raise ValueError("archive destination already owns another snapshot")
        if shutil.disk_usage(root).free < args.reserve_bytes + 1_500_000_000:
            raise ValueError("recovery consumes required host reserve")
        now = datetime.now(timezone.utc)
        if now >= args.deadline:
            raise ValueError("reservation expired before native capture")
        require_lease(args.lease, now)

    try:
        with (root / ".native-task.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if args.action == "submit":
                prepare()
                result = submit_once(Search(args.container, args.network), receipt, args.deadline, prepare)
            else:
                FENCE["verify"](root / "deployment-fence.json")
                BOUNDARY["check_container"](args.container, args.image_id, capture, archive)
                result = observe(Search(args.container, args.network), receipt)
    except (OSError, KeyError, ValueError, RuntimeError) as error:
        parser.exit(1, f"snapshot operation requires reconciliation ({type(error).__name__})\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
