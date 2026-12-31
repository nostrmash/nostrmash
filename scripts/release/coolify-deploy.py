#!/usr/bin/env python3
"""Pin and verify one exact deployment through Coolify."""

import argparse
import json
import os
from pathlib import Path
import re
import stat
import time
import urllib.error
import urllib.parse
import urllib.request

ID = re.compile(r"[a-z0-9][a-z0-9-]{5,63}")
SHA = re.compile(r"[a-f0-9]{40}")
WAITING = {"queued", "in_progress"}


class DenyRedirects(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Coolify:
    def __init__(self, base, bearer):
        url = urllib.parse.urlsplit(base)
        if url.scheme != "https" or not url.hostname or url.username or url.password or url.path.rstrip("/") or url.query or url.fragment:
            raise ValueError("Coolify origin must be a trusted HTTPS origin")
        if not bearer or not re.fullmatch(r"[!-~]+", bearer):
            raise ValueError("invalid Coolify bearer token")
        self.base = base.rstrip("/") + "/api/v1"
        self.bearer = bearer
        self.opener = urllib.request.build_opener(DenyRedirects())

    def request(self, method, path, body=None):
        raw = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.base + path, method=method, data=raw, headers={
            "Authorization": "Bearer " + self.bearer, "Content-Type": "application/json",
        })
        with self.opener.open(req, timeout=10) as response:
            payload = response.read(2_000_001)
        if len(payload) > 2_000_000:
            raise ValueError("Coolify response exceeds its bounded size")
        return json.loads(payload)


def check_application(client, uuid, repository, branch, *, production):
    app = client.request("GET", "/applications/" + uuid)
    if (app["uuid"], app["git_repository"], app["git_branch"], app["build_pack"]) != (uuid, repository, branch, "dockercompose"):
        raise ValueError("Coolify application, source or build pack differs from the configured target")
    if app["settings"]["is_auto_deploy_enabled"] is not False:
        raise ValueError("a separate Coolify webhook still owns deployment")
    if production and app["settings"]["is_preview_deployments_enabled"] is not False:
        raise ValueError("production application still accepts preview deployments")
    return app


def set_pin(client, uuid, repository, branch, target, *, production):
    result = client.request("PATCH", "/applications/" + uuid, {"git_commit_sha": target})
    if result["uuid"] != uuid or check_application(client, uuid, repository, branch, production=production)["git_commit_sha"] != target:
        raise ValueError("Coolify did not confirm the requested release pin")


def reconcile_restored_pin(client, uuid, repository, branch, failed, restored, deployment):
    """Fix the next deploy's source pin under the operator's recovery lock.

    The caller must fence other controllers, verify archive/runtime identity
    and check the full Coolify queue before calling. The deployment record is
    historical evidence and remains intact.
    """
    if (not ID.fullmatch(uuid) or not ID.fullmatch(deployment)
            or not all(SHA.fullmatch(sha) for sha in (failed, restored)) or failed == restored):
        raise ValueError("require the exact failed deployment and restored source")
    jobs_path = "/deployments/applications/" + uuid + "?take=1"

    def check_receipt():
        jobs = client.request("GET", jobs_path)["deployments"]
        if (len(jobs) != 1 or jobs[0]["deployment_uuid"] != deployment
                or jobs[0]["commit"] != failed or jobs[0]["status"] != "finished"):
            raise ValueError("Coolify deployment record changed during recovery")

    app = check_application(client, uuid, repository, branch, production=True)
    if app["git_commit_sha"] not in (failed, restored):
        raise ValueError("the configured release pin needs reconciliation")
    check_receipt()
    if app["git_commit_sha"] == failed:
        set_pin(client, uuid, repository, branch, restored, production=True)
    check_receipt()


def deploy(client, uuid, repository, branch, before, target, reason, *, production=False,
           sleep=time.sleep, clock=time.monotonic):
    if not ID.fullmatch(uuid) or not all(SHA.fullmatch(sha) for sha in (before, target)):
        raise ValueError("require one application ID and exact releases")
    app_path = "/applications/" + uuid

    application = check_application(client, uuid, repository, branch, production=production)
    expected_pins = (before,) if production else (before, "HEAD")
    if application["git_commit_sha"] not in expected_pins:
        raise ValueError("the configured release pin needs reconciliation")
    if application["git_commit_sha"] != target:
        set_pin(client, uuid, repository, branch, target, production=production)

    # The outer dispatcher already persisted its durable receipt. Ambiguity
    # after this request requires operator reconciliation, never a second POST.
    opts = urllib.parse.urlencode({"uuid": uuid, "force": "true" if reason != "runtime" else "false"})
    result = client.request("POST", "/deploy?" + opts)["deployments"]
    if len(result) != 1 or result[0]["resource_uuid"] != uuid or not ID.fullmatch(result[0].get("deployment_uuid", "")):
        raise ValueError("Coolify did not return one deployment receipt for the configured application")
    receipt = result[0]["deployment_uuid"]
    deadline = clock() + 1050  # Below the dispatcher's hook deadline.
    while clock() < deadline:
        # The application API deliberately omits its numeric database ID.
        # Scope the receipt to the documented application UUID endpoint.
        # Seeing a different newest deployment means another dispatcher ran.
        jobs = client.request("GET", "/deployments/applications/" + uuid + "?take=1")["deployments"]
        if len(jobs) != 1 or jobs[0]["deployment_uuid"] != receipt or jobs[0]["commit"] != target:
            raise ValueError("Coolify queued a different application or source revision")
        job = jobs[0]
        status = job["status"]
        if status == "finished":
            if check_application(client, uuid, repository, branch, production=production)["git_commit_sha"] != target:
                raise ValueError("the confirmed deployment pin changed")
            return {"deployment_uuid": receipt, "source": target, "status": status}
        if status not in WAITING:
            raise ValueError("Coolify did not finish the deployment")
        sleep(5)
    raise ValueError("Coolify did not confirm the deployment before its deadline")


def open_token(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077 or info.st_size > 1024:
        raise ValueError("a small private operator token file is required")
    return path.read_text().strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before")
    parser.add_argument("source")
    parser.add_argument("reason", choices=("runtime", "rollback", "infrastructure", "migration"))
    parser.add_argument("--target", choices=("staging", "production"), default="staging")
    args = parser.parse_args()
    prefix = f"NOSTRMASH_COOLIFY_{args.target.upper()}_"
    try:
        client = Coolify(os.environ[prefix + "ORIGIN"], open_token(Path(os.environ[prefix + "TOKEN_FILE"])))
        result = deploy(client, os.environ[prefix + "UUID"], os.environ[prefix + "REPOSITORY"],
                        os.environ[prefix + "BRANCH"], args.before, args.source, args.reason,
                        production=args.target == "production")
    except (OSError, ValueError, TypeError, KeyError) as error:
        # Never echo HTTP response bodies or configuration into alerts.
        message = str(error) if type(error) is ValueError else type(error).__name__
        parser.exit(1, f"Coolify did not confirm the {args.target} deployment ({message})\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
