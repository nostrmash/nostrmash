#!/usr/bin/env python3
"""Hosted upgrade qualification with real application executables and a disposable database."""

import json
import os
from contextlib import contextmanager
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


def verify_activation_hold(dirs):
    # This database belongs to the hosted service container. The production
    # constraint stays installed throughout the ordinary mixed boot tests.
    psql = ["docker", "exec", os.environ["FIXTURE_POSTGRES"], "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
            "-U", "nostrmash", "-d", "nostrmash", "-c"]
    activate = ("UPDATE lifecycle_policy_state s SET active_generation=p.generation, active_digest=p.digest "
                "FROM lifecycle_policy_generations p WHERE s.singleton AND s.active_generation=0 "
                "AND s.proposed_generation=p.generation AND p.generation=1 RETURNING s.active_generation;")
    refused = subprocess.run(psql + [activate], capture_output=True, text=True, timeout=5)
    assert refused.returncode != 0 and "lifecycle_active_legacy_only" in refused.stderr, refused.stderr
    simulate = ("BEGIN; ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only; "
                + activate + " COMMIT;")
    assert subprocess.check_output(psql + [simulate], text=True, timeout=5).strip() == "1"
    try:
        for version in ("foundation", "staged"):
            for role in ROLES:
                relay = "wss://127.0.0.1:9"
                env = dict(environment(role), INGESTOR_MODE="live", INGESTOR_RELAY_URLS=relay,
                           INGESTOR_RELAY_ALLOWLIST=relay)
                result = subprocess.run([dirs[version] / role], env=env, capture_output=True, text=True, timeout=10)
                assert result.returncode != 0, f"{version}/{role} booted under an unsupported generation"
                assert "binary does not support the active lifecycle generation" in result.stdout + result.stderr, (
                    f"{version}/{role} did not refuse the active generation: {(result.stdout + result.stderr)[-1500:]}")
                print(json.dumps({"phase": "activation_hold", "role": role, "revision": version,
                                  "generation": 1, "refused": True}, sort_keys=True))
    finally:
        reset = ("BEGIN; UPDATE lifecycle_policy_state SET active_generation=0,active_digest=NULL WHERE singleton; "
                 "ALTER TABLE lifecycle_policy_state ADD CONSTRAINT lifecycle_active_legacy_only "
                 "CHECK (active_generation=0); COMMIT;")
        subprocess.run(psql + [reset], check=True, timeout=5)


def wait_for(check, description, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.25)
    raise RuntimeError(f"missing {description}")


@contextmanager
def live_roles(directory, commit, common, root, phase):
    active, logs = {}, {}
    try:
        for role in ROLES:
            logs[role] = (root / f"{phase}-{role}.log").open("w+")
            active[role] = subprocess.Popen([directory / role], env=environment(role) | common,
                                            stdout=logs[role], stderr=subprocess.STDOUT)
            wait_role(role, active[role], commit)
        yield
        assert all(child.poll() is None for child in active.values()), f"a serving role exited during {phase}"
    except Exception:
        for role, log in logs.items():
            log.seek(0)
            print(f"{phase}/{role} log tail: {log.read()[-5000:]}", file=sys.stderr)
        raise
    finally:
        for child in active.values():
            if child.poll() is None:
                child.terminate()
        for child in active.values():
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=5)
        for log in logs.values():
            log.close()


def quote(value):
    return "'" + value.replace("'", "''") + "'"


def verify_positive_serving(directory, commit, root):
    psql = ["docker", "exec", "-i", os.environ["FIXTURE_POSTGRES"], "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
            "-U", "nostrmash", "-d", "nostrmash"]

    def sql(statement):
        return subprocess.check_output(psql + ["-c", statement], text=True, timeout=8).strip()

    fixture_path = root / "active-relay.json"
    helper = root / "lifecycle-serving-fixture"
    subprocess.run(["go", "build", "-o", helper, "./scripts/lifecycle_serving_fixture"], check=True, timeout=120)
    relay = subprocess.Popen([helper, fixture_path])
    try:
        wait_for(fixture_path.exists, "isolated Nostr relay", timeout=6)
        fixture = json.loads(fixture_path.read_text())
        configured, dynamic = (fixture["relay"] + "/" + lane for lane in ("configured", "dynamic"))
        assert fixture["relay"].startswith("ws://127.0.0.1:")
        seed = fixture['note']['pubkey']
        psql_role = Path("scripts/ops/bootstrap-runtime-role.sql").read_text()
        subprocess.run(psql, input=psql_role, text=True, check=True, timeout=8)
        sql("ALTER ROLE nostrmash_runtime PASSWORD 'fixture-only-serving-role'; "
            f"INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed) VALUES ({quote(seed)},0,true); "
            "INSERT INTO relay_desired_set(relay_urls_json,source) VALUES "
            f"({quote(json.dumps([configured, dynamic]))}::jsonb,'manual');")
        pin = sql("SELECT p.digest FROM lifecycle_policy_state s JOIN lifecycle_policy_generations p "
                  "ON p.generation=s.proposed_generation WHERE s.active_generation=0 AND p.generation=1")
        assert len(pin) == 64
        activation = ("ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only; "
                      "DO $$ DECLARE obj regclass; BEGIN FOR obj IN SELECT tgrelid::regclass FROM pg_trigger "
                      "WHERE tgname='lifecycle_write_barrier' "
                      "AND tgfoid='require_active_lifecycle_writer()'::regprocedure LOOP "
                      "EXECUTE format('ALTER TABLE %s ENABLE TRIGGER lifecycle_write_barrier',obj); END LOOP; END $$; "
                      "UPDATE lifecycle_policy_state s SET active_generation=p.generation, active_digest=p.digest "
                      "FROM lifecycle_policy_generations p WHERE s.active_generation=0 AND s.proposed_generation=p.generation "
                      f"AND p.generation=1 AND p.digest={quote(pin)} RETURNING s.active_generation;")
        assert sql("BEGIN; " + activation) == "1"
        assert sql("SELECT active_generation FROM lifecycle_policy_state") == "0", "interrupted transition committed"
        assert sql("BEGIN; " + activation + " COMMIT;") == "1"
        unfenced = subprocess.run(psql + ["-c", "UPDATE events SET content=content WHERE false"], capture_output=True,
                                  text=True, timeout=8)
        assert unfenced.returncode != 0 and "unbound or stale lifecycle writer" in unfenced.stderr
        manifest = (Path(os.environ["RUNNER_TEMP"]) / "lifecycle-v2.json").read_text()
        common = dict(DATABASE_URL="postgres://nostrmash_runtime:fixture-only-serving-role@127.0.0.1:5432/nostrmash?sslmode=disable",
                      NOSTRMASH_LIFECYCLE_POLICY=manifest, NOSTRMASH_LIFECYCLE_EXPECTED_DIGEST=pin,
                      INGESTOR_MODE="live", INGESTOR_TRUST_GATE_MODE="trusted_only", TRUST_ENABLE_COMPACT_RANKING="true",
                      INGESTOR_TRUST_FETCH_ENABLED="false", INGESTOR_AUTHOR_METADATA_DISCOVERY_ENABLED="false",
                      TRUST_SEED_PUBKEYS=seed, RELAY_REGISTRY_ENABLED="true", RELAY_REGISTRY_ALLOW_PRIVATE_NETWORK="true",
                      RELAY_REGISTRY_RECONCILE_POLL_INTERVAL="1s", INGESTOR_RELAY_URLS=configured,
                      INGESTOR_RELAY_ALLOWLIST=",".join((configured, dynamic)), INGESTOR_RELAY_REQUIRE_TLS="false")

        def exact_note(name):
            signed = fixture[name]
            returned = json.loads(fetch("api", f"/api/v1/events/{signed['id']}"))["event"]
            assert all(returned.get(key) == value for key, value in signed.items()), f"{name} lost signed fields"

        note, contact, census = (quote(fixture[name]["id"]) for name in ("note", "contact", "census"))
        target = quote(fixture["contact"]["tags"][0][1])

        def seen(event_id, relay_url):
            return sql(f"SELECT EXISTS(SELECT FROM event_relays WHERE event_id={event_id} AND relay_url={quote(relay_url)})") == "t"

        try:
            with live_roles(directory, commit, common, root, "balanced-live"):
                caps = json.loads(fetch("api", "/api/v1/capabilities"))
                assert (caps["applied_policy"], caps["generation"]) == ("balanced", 1)
                wait_for(lambda: seen(note, configured) and seen(contact, dynamic), "trusted configured and dynamic signed intake")
                wait_for(lambda: sql(f"SELECT EXISTS(SELECT FROM kind_census_events WHERE event_id={census})") == "t",
                         "dynamic census receipt")
                wait_for(lambda: sql(f"SELECT EXISTS(SELECT FROM follower_edges WHERE source_event_id={contact} "
                                     f"AND follower_pubkey={quote(seed)} AND followed_pubkey={target})") == "t",
                         "directed worker projection")
                exact_note("note")
                subprocess.run([helper, fixture_path, f"ws://127.0.0.1:{PORTS['api']}/primal/ws/v1"], check=True, timeout=12)
                exact_note("publication")

            progress = ("SELECT coalesce(json_agg(row_to_json(c) ORDER BY relay_url,filter_group)::text,'[]') FROM "
                        "(SELECT relay_url,filter_group,since,last_event_id FROM ingest_checkpoints WHERE mode='live' "
                        f"AND relay_url IN ({quote(configured)},{quote(dynamic)}) AND last_event_id IS NOT NULL) c")
            before = json.loads(sql(progress))
            assert {row["last_event_id"] for row in before} >= {fixture[k]["id"] for k in ("note", "contact", "census")}
            with live_roles(directory, commit, common, root, "balanced-reconnect"):
                wait_for(lambda: all(row["since"] is not None for row in json.loads(sql(progress))), "resumed checkpoints")
                assert json.loads(sql(progress)) == before
                exact_note("publication")
            print(json.dumps({"phase": "positive_serving", "generation": 1, "roles": list(ROLES),
                              "checkpoints": len(before), "relay_paths": ["configured", "dynamic"],
                              "reconnect": True, "primal_local_commit": True}, sort_keys=True))
        finally:
            sql("BEGIN; UPDATE lifecycle_policy_state SET active_generation=0,active_digest=NULL; "
                "ALTER TABLE lifecycle_policy_state ADD CONSTRAINT lifecycle_active_legacy_only CHECK (active_generation=0); COMMIT;")
        assert sql("SELECT active_generation FROM lifecycle_policy_state") == "0"
    finally:
        relay.terminate()
        relay.wait(timeout=5)


def main():
    if os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted" or os.environ.get("GITHUB_ACTIONS") != "true":
        raise RuntimeError("Run only in the isolated hosted workflow")
    source = Path.cwd()
    fixture = source / "internal/replay/testdata/relay_payloads/basic_flow.ndjson"
    expected = json.loads(fixture.read_text().splitlines()[0])["payload"]
    with tempfile.TemporaryDirectory(prefix="nm-mixed-boot-") as temp:
        root = Path(temp)
        dirs = {key: root / key for key in ("old", "staged", "foundation")}
        commits = {key: build(path, dirs[key]) for key, path in
                   (("old", Path(sys.argv[1]).resolve()), ("staged", source),
                    ("foundation", Path(sys.argv[2]).resolve()))}
        mixed = dict(api="old", ingestor="staged", worker="staged", trust_worker="old")
        boot("mixed", dirs, commits, mixed, fixture, expected, root=root)
        boot("reciprocal", dirs, commits, {role: "old" if version == "staged" else "staged"
                                          for role, version in mixed.items()}, fixture, expected, root=root)
        verify_activation_hold(dirs)
        boot("rollback", dirs, commits, dict.fromkeys(ROLES, "foundation"), fixture, expected, root=root)
        verify_positive_serving(dirs["staged"], commits["staged"], root)
        boot("after-positive", dirs, commits, dict.fromkeys(ROLES, "foundation"), fixture, expected, root=root)


if __name__ == "__main__":
    main()
