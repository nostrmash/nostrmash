#!/usr/bin/env python3
"""Hold the Coolify deployment controller during a bounded search recovery."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time


ACTIVE = ("queued", "in_progress")


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=30).strip()


def inspect(name):
    value, = json.loads(docker("inspect", "--type", "container", name))
    return value


def save(path, value):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as file:
        temporary = Path(file.name)
        try:
            json.dump(value, file, sort_keys=True)
            file.flush()
            os.fsync(file.fileno())
            os.replace(temporary, path)
            directory = os.open(path.parent, os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temporary.unlink(missing_ok=True)


def scalar(connection, statement):
    # psql emits a fixed sentinel only if every query succeeds. Reading a
    # single line is safe under the SQL lock and the local command duration.
    connection.stdin.write(statement + "\n")
    connection.stdin.flush()
    return connection.stdout.readline().strip()


def fence(state, controller, database):
    if state.exists():
        raise ValueError("a prior maintenance receipt needs reconciliation")
    running = inspect(controller)
    policy = running["HostConfig"]["RestartPolicy"]
    if running["Name"] != "/" + controller or not running["State"]["Running"]:
        raise ValueError("expected one running Coolify controller")
    if policy["Name"] not in ("always", "unless-stopped"):
        raise ValueError("unknown controller restart policy")
    with subprocess.Popen(["docker", "exec", "-i", database, "sh", "-c",
                           'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as db:
        try:
            # Block the receipt insert or state change needed by webhook, API,
            # manual restart, rollback and scheduled deploys while stopping
            # the controller. An already-running job is never interrupted.
            result = scalar(db, "BEGIN; SET LOCAL lock_timeout='300ms'; SET LOCAL statement_timeout='2s'; "
                            "SET LOCAL idle_in_transaction_session_timeout='55s'; "
                            "LOCK TABLE application_deployment_queues IN SHARE ROW EXCLUSIVE MODE NOWAIT; "
                            "SELECT count(*) FROM application_deployment_queues WHERE status IN ('queued','in_progress');")
            if result != "0":
                raise ValueError("deployment queue is busy or could not be fenced")
            receipt = {"id": running["Id"], "controller": controller, "database": database,
                       "restart": policy["Name"], "stage": "prepared"}
            save(state, receipt)
            docker("update", "--restart=no", running["Id"])
            docker("stop", "--time", "12", running["Id"])
            verify(state)
            if scalar(db, "SELECT count(*) FROM application_deployment_queues WHERE status IN ('queued','in_progress');") != "0":
                raise ValueError("deployment queue was no longer empty at the cut")
            receipt["stage"] = "fenced"
            save(state, receipt)
        finally:
            db.stdin.close()  # Disconnect rolls back the queue lock.
            try:
                db.wait(timeout=5)
            except subprocess.TimeoutExpired:
                db.terminate()
                db.wait(timeout=5)


def verify(state):
    receipt = json.loads(state.read_text())
    controller = inspect(receipt["controller"])
    if (controller["Id"] != receipt["id"] or controller["State"]["Running"] or
            controller["HostConfig"]["RestartPolicy"]["Name"] != "no"):
        raise ValueError("deployment controller is not durably excluded")
    return receipt


def resume(state):
    receipt = json.loads(state.read_text())
    controller = inspect(receipt["controller"])
    if controller["Id"] != receipt["id"] or receipt["restart"] not in ("always", "unless-stopped"):
        raise ValueError("controller identity or original restart policy changed")
    docker("update", "--restart=" + receipt["restart"], receipt["id"])
    docker("start", receipt["id"])
    deadline = time.monotonic() + 50
    while time.monotonic() < deadline:
        running = inspect(receipt["controller"])
        if (running["Id"] == receipt["id"] and running["State"]["Health"]["Status"] == "healthy" and
                running["HostConfig"]["RestartPolicy"]["Name"] == receipt["restart"]):
            receipt["stage"] = "restored"
            save(state, receipt)
            return
        time.sleep(2)
    raise ValueError("the original deployment controller is not healthy yet")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("fence", "verify", "resume"))
    parser.add_argument("state", type=Path, help="receipt in a private host recovery directory outside Coolify")
    parser.add_argument("--controller", default="coolify")
    parser.add_argument("--database", default="coolify-db")
    parser.add_argument("--baseline-restored", action="store_true", help="confirm no snapshot is outstanding and normal search configuration is verified")
    args = parser.parse_args()
    if not args.state.parent.is_dir() or args.state.parent.stat().st_mode & 0o077:
        parser.error("a private existing host directory is required")
    if args.action == "resume" and not args.baseline_restored:
        parser.error("verify the search baseline and terminal snapshot disposition before resuming")
    with (args.state.parent / ".deployment-fence.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.action == "fence":
            fence(args.state, args.controller, args.database)
        elif args.action == "verify":
            verify(args.state)
        else:
            resume(args.state)
    print(json.dumps({"controller_action": args.action, "stage": json.loads(args.state.read_text())["stage"]}))


if __name__ == "__main__":
    main()
