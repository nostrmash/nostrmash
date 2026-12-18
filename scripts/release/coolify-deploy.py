#!/usr/bin/env python3
"""Pin and verify one exact staged deployment through Coolify v4.7.12."""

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


def deploy(client, uuid, repository, branch, before, target, reason, *, sleep=time.sleep, clock=time.monotonic):
    if not ID.fullmatch(uuid) or not all(SHA.fullmatch(sha) for sha in (before, target)):
        raise ValueError("require one application ID and exact releases")
    app_path = "/applications/" + uuid

    def checked_application():
        app = client.request("GET", app_path)
        if (app["uuid"], app["git_repository"], app["git_branch"], app["build_pack"]) != (uuid, repository, branch, "dockercompose"):
            raise ValueError("Coolify application, source or build pack differs from staging")
        if app["settings"]["is_auto_deploy_enabled"] is not False:
            raise ValueError("a separate Coolify webhook still owns deployment")
        return app

    application = checked_application()
    if application["git_commit_sha"] not in (before, "HEAD"):
        raise ValueError("the configured release pin needs reconciliation")
    if application["git_commit_sha"] != target:
        result = client.request("PATCH", app_path, {"git_commit_sha": target})
        if result["uuid"] != uuid or checked_application()["git_commit_sha"] != target:
            raise ValueError("Coolify did not confirm the requested release pin")

    # The outer dispatcher already persisted its durable receipt. Ambiguity
    # after this request requires operator reconciliation, never a second POST.
    opts = urllib.parse.urlencode({"uuid": uuid, "force": "true" if reason != "runtime" else "false"})
    result = client.request("POST", "/deploy?" + opts)["deployments"]
    if len(result) != 1 or result[0]["resource_uuid"] != uuid or not ID.fullmatch(result[0].get("deployment_uuid", "")):
        raise ValueError("Coolify did not return one deployment receipt for this staging application")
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
            if checked_application()["git_commit_sha"] != target:
                raise ValueError("the confirmed deployment pin changed")
            return {"deployment_uuid": receipt, "source": target, "status": status}
        if status not in WAITING:
            raise ValueError("Coolify did not finish the staged deployment")
        sleep(5)
    raise ValueError("Coolify did not confirm the staged deployment before its deadline")


def open_token(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077 or info.st_size > 1024:
        raise ValueError("a small private operator token file is required")
    return path.read_text().strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before")
    parser.add_argument("target")
    parser.add_argument("reason", choices=("runtime", "rollback", "infrastructure", "migration"))
    args = parser.parse_args()
    try:
        client = Coolify(os.environ["NOSTRMASH_COOLIFY_STAGING_ORIGIN"],
                        open_token(Path(os.environ["NOSTRMASH_COOLIFY_STAGING_TOKEN_FILE"])))
        result = deploy(client, os.environ["NOSTRMASH_COOLIFY_STAGING_UUID"],
                        os.environ["NOSTRMASH_COOLIFY_STAGING_REPOSITORY"],
                        os.environ["NOSTRMASH_COOLIFY_STAGING_BRANCH"], args.before, args.target, args.reason)
    except (OSError, ValueError, TypeError, KeyError) as error:
        # Never echo HTTP response bodies or configuration into alerts.
        message = str(error) if type(error) is ValueError else type(error).__name__
        parser.exit(1, f"Coolify staging did not confirm the deployment ({message})\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
