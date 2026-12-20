#!/usr/bin/env python3
"""Hosted upgrade qualification with real application executables and a disposable database."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import urllib.request


ROLES = ("api", "ingestor", "worker", "trust_worker")
PORTS = {"api": 18320, "ingestor": 18321, "worker": 18322, "trust_worker": 18323}


def build(source, target):
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
    target.mkdir()
    subprocess.run(["go", "build", "-trimpath", "-ldflags", f"-X main.buildCommit={commit}",
                    "-o", str(target) + "/", *(f"./cmd/{r}" for r in ROLES)],
                   cwd=source, check=True, timeout=220)
    return commit


def environment(role):
    return dict(os.environ, MIGRATE_ON_BOOT="false", DATABASE_MAX_CONNS="8", ENVIRONMENT="development",
                HTTP_ADDR=f"127.0.0.1:{PORTS['api']}", METRICS_ADDR=f"127.0.0.1:{PORTS[role]}",
                MEILI_ENABLED="false", RELAY_REGISTRY_ENABLED="false", API_RELAY_FALLBACK_ENABLED="false",
                INGESTOR_MODE="replay", INGESTOR_BACKFILL_ENABLED="false", TRUST_ENABLE_REDIS_SYNC="false",
                TRUST_ENABLE_SCORE_COMPUTE="true", TRUST_ENABLE_QUALIFIED_AUDIENCE="false")


def fetch(role, path):
    with urllib.request.urlopen(f"http://127.0.0.1:{PORTS[role]}{path}", timeout=1) as response:
        return response.read()


def wait_role(role, process, commit):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline and process.poll() is None:
        try:
            metrics = fetch(role, "/metrics").decode()
            if any(line.startswith("nostrmash_build_info{") and f'commit="{commit}"' in line
                   for line in metrics.splitlines()):
                if role == "api":
                    fetch(role, "/ready")
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"{role} failed to become ready at {commit}")


def boot(name, dirs, commits, versions, fixture, expected, *, root):
    active = {}
    logs = {}
    try:
        for role in ("api", "worker", "trust_worker"):
            logs[role] = (root / f"{name}-{role}.log").open("w+")
            version = versions[role]
            active[role] = subprocess.Popen([dirs[version] / role], env=environment(role),
                                            stdout=logs[role], stderr=subprocess.STDOUT)
            wait_role(role, active[role], commits[version])
        ingestor_version = versions["ingestor"]
        logs["ingestor"] = (root / f"{name}-ingestor.log").open("w+")
        subprocess.run([dirs[ingestor_version] / "ingestor"], stdout=logs["ingestor"], stderr=subprocess.STDOUT,
                       env=dict(environment("ingestor"), INGESTOR_REPLAY_FIXTURE_PATH=str(fixture)), timeout=30, check=True)
        logs["ingestor"].seek(0)
        assert "replay_completed" in logs["ingestor"].read(), "real replay did not complete"
        assert all(child.poll() is None for child in active.values()), "serving role exited during replay"
        capabilities = json.loads(fetch("api", "/api/v1/capabilities"))
        assert capabilities["applied_policy"] == "legacy"
        event = json.loads(fetch("api", f"/api/v1/events/{expected['id']}"))["event"]
        # Native responses can add display fields outside the signed Nostr
        # object. Every field covered by the signed preimage and the proof
        # itself must survive the version transition unchanged.
        fields = ("id", "pubkey", "created_at", "kind", "tags", "content", "sig")
        different = [field for field in fields if event.get(field) != expected[field]]
        assert not different, f"mixed-version read changed signed fields: {different}"
        print(json.dumps({"phase": name, "applied": capabilities["applied_policy"],
                          "roles": {role: commits[version] for role, version in versions.items()}}, sort_keys=True))
    except Exception:
        for role, log in logs.items():
            log.seek(0)
            print(f"{role} log tail: {log.read()[-4500:]}", file=sys.stderr)
        raise
    finally:
        for child in active.values():
            if child.poll() is None:
                child.terminate()
        for child in active.values():
            try:
                child.wait(timeout=8)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=5)
        for log in logs.values():
            log.close()


def main():
    if os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted" or os.environ.get("GITHUB_ACTIONS") != "true":
        raise RuntimeError("Run only in the isolated hosted workflow")
    source = Path.cwd()
    fixture = source / "internal/replay/testdata/relay_payloads/basic_flow.ndjson"
    expected = json.loads(fixture.read_text().splitlines()[0])["payload"]
    with tempfile.TemporaryDirectory(prefix="nm-mixed-boot-") as temp:
        root = Path(temp)
        dirs = {key: root / key for key in ("old", "staged")}
        commits = {key: build(path, dirs[key]) for key, path in
                   (("old", Path(sys.argv[1]).resolve()), ("staged", source))}
        mixed = dict(api="old", ingestor="staged", worker="staged", trust_worker="old")
        boot("mixed", dirs, commits, mixed, fixture, expected, root=root)
        boot("reciprocal", dirs, commits, {role: "old" if version == "staged" else "staged"
                                          for role, version in mixed.items()}, fixture, expected, root=root)
        boot("rollback", dirs, commits, dict.fromkeys(ROLES, "old"), fixture, expected, root=root)


if __name__ == "__main__":
    main()
