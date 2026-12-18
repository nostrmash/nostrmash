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


def exercise_maintenance(client, application, before, scripts, root):
    state = root / "search-window"
    state.mkdir(mode=0o700)
    hold = [sys.executable, str(scripts.parent / "ops/fence-meili-recovery-deployments.py")]
    receipt = str(state / "receipt.json")
    subprocess.run(hold + ["fence", receipt], check=True, timeout=60)
    try:
        subprocess.run(hold + ["verify", receipt], check=True, timeout=20)
        assert running_marker() == "baseline", "controller exclusion stopped the serving application"
        try:
            client.request("POST", f"/deploy?uuid={application}&force=true")
        except OSError:
            pass
        else:
            raise AssertionError("deployment API remained accessible during controller exclusion")
        assert running_marker() == "baseline", "a deployment crossed the maintenance fence"
    finally:
        subprocess.run(hold + ["resume", receipt, "--baseline-restored"], check=True, timeout=70)
    assert client.request("GET", "/applications/" + application)["git_commit_sha"] == before
    assert running_marker() == "baseline"
    print(json.dumps({"maintenance_controller_excluded": True, "serving_app_unchanged": True,
                      "restored_exact_controller_and_policy": True}, sort_keys=True))


def exercise(root, before, candidate, port):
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
        "is_auto_deploy_enabled": False, "instant_deploy": False, "autogenerate_domain": False,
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
    if os.environ.get("NOSTRMASH_COOLIFY_MAINTENANCE_ONLY") == "true":
        exercise_maintenance(client, application, before, scripts, root)
        return

    # The dispatcher runs unchanged. Only the serving identity reader is
    # adapted for this single-service fixture rather than four NostrMash roles.
    dispatch = runtime["dispatch"]
    dispatch.__globals__["deployed_source"] = lambda _: {"baseline": before, "candidate": candidate}[running_marker()]
    stage = root / "state"
    stage.mkdir(mode=0o700)
    delayed_hook = root / "deploy-interrupt"
    delayed_hook.write_text(f'#!/bin/sh\nset -eu\npython3 -B "{scripts / "coolify-deploy.py"}" "$@"\nexit 75\n')
    delayed_hook.chmod(0o700)
    ordinary_hook = root / "deploy"
    ordinary_hook.write_text(f'#!/bin/sh\nexec python3 -B "{scripts / "coolify-deploy.py"}" "$@"\n')
    ordinary_hook.chmod(0o700)
    marker = stage / "in-flight.json"
    prepare = Path("/usr/bin/true")

    with ThreadPoolExecutor(max_workers=1) as executor:
        first_dispatch = executor.submit(dispatch, stage, "fixture", candidate, None, prepare, delayed_hook)
        wait_for(marker.exists)
        try:
            dispatch(stage, "fixture", candidate, None, prepare, ordinary_hook)
        except BlockingIOError:
            pass
        else:
            raise AssertionError("a second dispatcher acquired release ownership")
        try:
            first_dispatch.result(timeout=240)
        except subprocess.CalledProcessError as error:
            assert error.returncode == 75
        else:
            raise AssertionError("the injected ambiguous result was lost")

    wait_for(lambda: running_marker() == "candidate")
    assert marker.exists()
    subprocess.run(["docker", "restart", "coolify"], check=True, capture_output=True, timeout=45)

    def pin_survived_restart():
        try:
            return client.request("GET", "/applications/" + application)["git_commit_sha"] == candidate
        except OSError:
            return False

    wait_for(pin_survived_restart, seconds=90)
    assert dispatch(stage, "fixture", candidate, None, prepare, ordinary_hook)["action"] == "confirmed_after_restart"
    assert not marker.exists()
    dispatch(stage, "fixture", before, "rollback", prepare, ordinary_hook)
    wait_for(lambda: running_marker() == "baseline")

    alert = root / "alert"
    alert_hook = root / "alert-hook"
    alert_hook.write_text(f'#!/bin/sh\nprintf "%s %s %s\\n" "$1" "$2" "$3" > "{alert}"\n')
    alert_hook.chmod(0o700)
    error = subprocess.run([sys.executable, str(scripts / "runtime-changes.py"), candidate,
                            "--compose-project", "absent-disposable-release", "--dispatch-state", str(stage),
                            "--prepare-hook", str(prepare), "--deploy-hook", str(ordinary_hook),
                            "--alert-hook", str(alert_hook)], capture_output=True, check=False, timeout=15)
    assert error.returncode == 1 and alert.read_text().split() == ["absent-disposable-release", candidate, "ValueError"]
    print(json.dumps({"baseline": before, "candidate": candidate, "real_controller": "4.7.12",
                      "serialized": True, "reconciled_after_restart": True, "rollback_verified": True,
                      "local_alert_delivered": True}, sort_keys=True))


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
            exercise(work, sys.argv[2], sys.argv[3], proxy.server_port)
        finally:
            proxy.shutdown()
            server.join()
