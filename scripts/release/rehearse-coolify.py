#!/usr/bin/env python3
"""Exercise the real Coolify deployment contract with a private hosted test application."""

from concurrent.futures import ThreadPoolExecutor
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import runpy
import ssl
import subprocess
import sys
import threading
import time


class LocalProxy(BaseHTTPRequestHandler):
    # Forward only to the fixture controller. The production hook still uses
    # its real HTTPS transport without an insecure-path exception.
    def proxy(self):
        if not self.path.startswith("/api/v1/"):
            self.send_error(404)
            return
        size = int(self.headers.get("Content-Length", 0))
        if size > 65536:
            self.send_error(413)
            return
        backend = http.client.HTTPConnection("127.0.0.1", 8000, timeout=20)
        try:
            headers = {key: self.headers[key] for key in ("Authorization", "Content-Type") if key in self.headers}
            backend.request(self.command, self.path, self.rfile.read(size), headers)
            reply = backend.getresponse()
            body = reply.read(2_000_001)
            self.send_response(reply.status)
            self.send_header("Content-Type", reply.getheader("Content-Type", "application/json"))
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            self.send_error(503)
        finally:
            backend.close()

    do_GET = do_PATCH = do_POST = proxy

    def log_message(self, *_):
        pass


def wait_for(check, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.25)
    raise RuntimeError("isolated deployment did not reach the expected state")


def running_marker():
    ids = subprocess.check_output(["docker", "ps", "-q", "--filter", "label=com.docker.compose.service=probe"],
                                  text=True, timeout=5).split()
    if len(ids) != 1:
        return None
    result = subprocess.run(["docker", "exec", ids[0], "cat", "/tmp/nm-release"], text=True,
                            capture_output=True, timeout=5)
    return result.stdout.strip() if result.returncode == 0 else None


def deployment_diagnostic(client, application):
    jobs = client.request("GET", "/deployments/applications/" + application + "?take=1")["deployments"]
    if not jobs:
        return
    job = jobs[0]
    # The scoped list can omit logs under the API's secret-read policy.
    # Inspect the single fixture record inside the disposable controller and
    # emit only fixed diagnostic categories. No raw controller output leaves it.
    query = r"""<?php
require '/var/www/html/vendor/autoload.php';
$app = require '/var/www/html/bootstrap/app.php';
$app->make(Illuminate\Contracts\Console\Kernel::class)->bootstrap();
$jobs = App\Models\ApplicationDeploymentQueue::where('deployment_uuid', getenv('NM_FIXTURE_JOB'))->limit(1)->get();
$failed = Illuminate\Support\Facades\DB::table('failed_jobs')->latest('id')->limit(4)->get(['exception']);
echo json_encode([
    "logs" => $jobs->map(fn ($job) => json_decode($job->getRawOriginal('logs') ?? '[]', true))->first(),
    "exceptions" => $failed->pluck('exception'),
]);
"""
    result = subprocess.run(["docker", "exec", "-i", "-e", "NM_FIXTURE_JOB=" + job["deployment_uuid"],
                             "coolify", "php"], input=query, capture_output=True, text=True, timeout=10)
    diagnostic = json.loads(result.stdout) if result.returncode == 0 else {}
    pattern = (r"Permission denied|Host key verification failed|Could not resolve hostname|"
               r"Connection refused|Connection timed out|could not read Username|"
               r"repository not found|Could not resolve host|invalid reference format|"
               r"manifest unknown|pull access denied|no such network|not found|"
               r"does not exist|not available|not reachable|not usable|access denied|"
               r"already in use|failed to fetch|invalid volume|cannot find|No such file or directory|"
               r"could not connect|Unable to connect|Connection closed|invalid format|missing|"
               r"Locked|Network is unreachable|REMOTE HOST IDENTIFICATION HAS CHANGED|"
               r"Starting deployment|Preparing container|Compose file|unsupported|fatal|exception|denied|"
               r"error fetching|the provided|deployment was canceled|Exception in worker|invalid|"
               r"Server not configured|destination|SSH host key|not trusted|blocked|"
               r"No query results for model|Maximum attempts|MaxAttemptsExceededException|"
               r"Typed property|must not be accessed before initialization|attempt to read property|"
               r"Database connection|Undefined array key|unserialize|TypeError|"
               r"Environment Variable|Dockerfile|Target class|unsafe|not allowed|"
               r"Authentication failed|SQLSTATE\[[A-Z0-9]+\]|Serialization of|Call to a member function")
    messages = [str(entry.get("output", "")) for entry in diagnostic.get("logs") or [] if isinstance(entry, dict)]
    for exception in diagnostic.get("exceptions", []):
        messages.append(exception.splitlines()[0])
    origins = sorted(set(re.findall(r"/app/(Jobs|Models|Actions)/([A-Za-z]+\.php):(\d+)", "\n".join(messages))))
    categories = [sorted(set(re.findall(pattern, message, re.IGNORECASE))) for message in messages]
    print(json.dumps({"fixture_deployment_status": job.get("status"), "stored_messages": len(messages),
                      "failure_origins": origins, "failure_categories": [category for category in categories if category]}, sort_keys=True))


def running_probe():
    ids = docker("ps", "-q", "--filter", "label=com.docker.compose.service=probe").split()
    if len(ids) != 1:
        raise ValueError("the fixture must have exactly one running probe")
    return json.loads(docker("inspect", ids[0]))[0]


def docker(*args, timeout=30):
    return subprocess.check_output(["docker", *args], text=True, timeout=timeout).strip()


def capture_probe(root):
    probe = running_probe()
    config = probe["Config"]
    labels = config["Labels"]
    project = labels["com.docker.compose.project"]
    networks = probe["NetworkSettings"]["Networks"]
    compose = {"name": project, "services": {"probe": {
        "container_name": probe["Name"].removeprefix("/"),
        "image": probe["Image"], "pull_policy": "never",
        "command": config["Cmd"], "entrypoint": config["Entrypoint"],
        "healthcheck": {"test": config["Healthcheck"]["Test"], "interval": "1s", "timeout": "1s", "retries": 5},
        "labels": {key: value for key, value in labels.items() if not key.startswith("com.docker.compose.")},
        "networks": list(networks),
    }}, "networks": {network: {"external": True, "name": network} for network in networks}}
    docker("image", "save", "-o", str(root / "previous.tar"), probe["Image"], timeout=45)
    return project, compose, probe["Image"]


def exercise(root, before, candidate, successor, port):
    scripts = Path(__file__).parent.resolve()
    coolify = runpy.run_path(str(scripts / "coolify-deploy.py"))
    runtime = runpy.run_path(str(scripts / "runtime-changes.py"))
    bootstrap = json.loads((root / "bootstrap.json").read_text().splitlines()[-1])
    repository = os.environ["GITHUB_REPOSITORY"]
    branch = os.environ["GITHUB_REF_NAME"]
    origin = f"https://localhost:{port}"
    client = coolify["Coolify"](origin, bootstrap["token"])
    application = client.request("POST", "/applications/public", {
        "project_uuid": bootstrap["project"], "server_uuid": bootstrap["server"],
        "environment_uuid": bootstrap["environment"], "git_repository": f"https://github.com/{repository}", "git_branch": branch,
        "git_commit_sha": before, "build_pack": "dockercompose",
        "docker_compose_location": "/.github/fixtures/coolify/docker-compose.yml",
        "is_auto_deploy_enabled": False, "is_preview_deployments_enabled": False, "instant_deploy": False, "autogenerate_domain": False,
        "name": "disposable exact pin fixture",
    })["uuid"]
    # Coolify normalizes a public GitHub URL to owner/repository. The hook
    # compares the stored source, not a second representation supplied here.
    assert client.request("GET", "/applications/" + application)["git_repository"] == repository
    token_file = root / "token"
    token_file.write_text(bootstrap["token"])
    token_file.chmod(0o600)
    os.environ.update(NOSTRMASH_COOLIFY_STAGING_ORIGIN=origin, NOSTRMASH_COOLIFY_STAGING_TOKEN_FILE=str(token_file),
                      NOSTRMASH_COOLIFY_STAGING_UUID=application, NOSTRMASH_COOLIFY_STAGING_REPOSITORY=repository,
                      NOSTRMASH_COOLIFY_STAGING_BRANCH=branch)
    try:
        first = coolify["deploy"](client, application, repository, branch, before, before, "runtime")
    except Exception:
        deployment_diagnostic(client, application)
        raise
    assert first["source"] == before
    wait_for(lambda: running_marker() == "baseline")
    project, compose, image = capture_probe(root)
    assert project == application
    repo = subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip()
    assert all(len(sha) == 40 for sha in (before, candidate, successor))
    assert subprocess.run(["git", "-C", repo, "merge-base", "--is-ancestor", candidate, successor]).returncode == 0

    # Release identity and lifecycle attestations are fixture inputs. The
    # installed production artifacts and PostgreSQL are qualified separately.
    dispatch = runtime["dispatch"]
    publication = dispatch.__globals__["published_release"]
    offered = dict(id=34, tag_name="v0.1.0-rc.34", source=candidate)
    publication.latest_release = lambda: offered.copy()
    publication.qualify = lambda release: release["source"]
    dispatch.__globals__["deployed_source"] = lambda _: {"baseline": before, "candidate": candidate,
                                                          "successor": successor}[running_marker()]
    stage = root / "state"
    stage.mkdir(mode=0o700)
    deploy_hook = root / "deploy"
    deploy_hook.write_text(f'#!/bin/sh\nexec python3 -B "{scripts / "coolify-deploy.py"}" "$@"\n')
    deploy_hook.chmod(0o700)
    finalizer = root / "finalize"
    halt = root / "interrupt-finalize"
    halt.touch()
    finalizer.write_text(f'#!/bin/sh\nset -eu\ntest ! -f "{halt}"\n')
    finalizer.chmod(0o700)
    marker = stage / "in-flight.json"
    serial = (stage, project, None, None, Path("/usr/bin/true"), deploy_hook, finalizer)

    with ThreadPoolExecutor(max_workers=1) as executor:
        first_dispatch = executor.submit(dispatch, *serial, publication=True)
        wait_for(marker.exists)
        try:
            dispatch(*serial, publication=True)
        except BlockingIOError:
            pass
        else:
            raise AssertionError("a second dispatcher acquired release ownership")
        try:
            first_dispatch.result(timeout=240)
        except subprocess.CalledProcessError:
            pass
        else:
            raise AssertionError("the interrupted finalization was lost")

    wait_for(lambda: running_marker() == "candidate")
    assert json.loads(marker.read_text())["deploy_verified"] is True
    assert json.loads((stage / "published-release.json").read_text())["handled"] is False
    docker("restart", "coolify", timeout=45)

    def pin_survived_restart():
        try:
            return client.request("GET", "/applications/" + application)["git_commit_sha"] == candidate
        except OSError:
            return False

    wait_for(pin_survived_restart, seconds=90)
    halt.unlink()
    assert dispatch(*serial, publication=True)["action"] == "confirmed_after_restart"
    assert not marker.exists()
    ticket = stage / "published-release.json"
    receipt = ticket.read_bytes()
    assert json.loads(receipt)["handled"] is True
    assert dispatch(*serial, publication=True)["action"] == "already_handled"

    controller = client.request("GET", "/deployments/applications/" + application + "?take=1")["deployments"]
    assert len(controller) == 1
    assert controller[0]["status"] == "finished" and controller[0]["commit"] == candidate
    assert running_probe()["Image"] != image
    restore = root / "restore.json"
    restore.write_text(json.dumps(compose))
    docker("image", "load", "-i", str(root / "previous.tar"), timeout=45)
    docker("compose", "-p", project, "-f", str(restore), "up", "-d", "--no-build",
           "--pull", "never", "--no-deps", "--force-recreate", "--wait", "--wait-timeout", "25", "probe", timeout=45)
    wait_for(lambda: running_marker() == "baseline")
    restored = running_probe()
    assert restored["Image"] == image
    assert restored["State"]["Health"]["Status"] == "healthy"
    for _ in range(2):
        coolify["reconcile_restored_pin"](client, application, repository, branch, candidate, before,
                                          controller[0]["deployment_uuid"])
    assert ticket.read_bytes() == receipt
    assert dispatch(*serial, publication=True)["action"] == "already_handled"
    assert running_marker() == "baseline"

    offered.update(id=35, tag_name="v0.1.0-rc.35", source=successor)
    assert dispatch(*serial, publication=True)["deployed"] == successor
    wait_for(lambda: running_marker() == "successor")
    assert client.request("GET", "/applications/" + application)["git_commit_sha"] == successor
    assert json.loads(ticket.read_text())["source"] == successor
    assert not marker.exists()
    print(json.dumps({"reverse_activated": before, "restored_image": image, "reconciled_pin": before,
                      "receipt_preserved": candidate, "subsequent_deployment": successor,
                      "real_controller": "4.7.13"}, sort_keys=True))


if __name__ == "__main__":
    if os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted" or os.environ.get("GITHUB_ACTIONS") != "true":
        raise RuntimeError("Run only on the disposable hosted runner")
    work = Path(sys.argv[1])
    with ThreadingHTTPServer(("127.0.0.1", 0), LocalProxy) as proxy:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(work / "tls.crt", work / "tls.key")
        proxy.socket = context.wrap_socket(proxy.socket, server_side=True)
        server = threading.Thread(target=proxy.serve_forever)
        server.start()
        try:
            exercise(work, sys.argv[2], sys.argv[3], sys.argv[4], proxy.server_port)
        finally:
            proxy.shutdown()
            server.join()
