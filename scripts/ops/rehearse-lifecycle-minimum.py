#!/usr/bin/env python3
"""Hosted upgrade qualification with real application executables and a disposable database."""

import json
import os
from contextlib import contextmanager
from urllib.error import HTTPError
from datetime import datetime, timedelta, timezone
from pathlib import Path
import stat
import subprocess
import threading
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
    with urllib.request.urlopen(f"http://127.0.0.1:{PORTS[role]}{path}", timeout=4) as response:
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
        for version in ("old", "staged"):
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


def verify_live_crawler(sql, fixture, configured, directory, commit, common, root):
    permit = root / "crawl-permit.json"
    maximum_wal = 64 << 20
    crawl_env = common | dict(INGESTOR_CONTACT_CRAWL_ENABLED="true", INGESTOR_CONTACT_CRAWL_PILOT_FILE=str(permit),
                              INGESTOR_CONTACT_CRAWL_INTERVAL="1s", INGESTOR_CONTACT_CRAWL_BATCH_SIZE="1",
                              INGESTOR_CONTACT_CRAWL_MAX_RELAYS_PER_PUBKEY="1", INGESTOR_CONTACT_CRAWL_RELAY_ALLOWLIST=configured,
                              WORKER_BACKFILL_CONCURRENCY="1")

    def grant(process, maximum, author="", extension=75):
        now = datetime.now(timezone.utc)
        value = {"author": author, "mode": "first_import_v2" if author else "first_import_adaptive_v1",
                 "lease": {"process": process, "expires_at": (now + timedelta(seconds=extension)).isoformat(),
                           "maximum": {"authors": maximum, "requests": maximum, "bytes": maximum * ((3 << 20) + (64 << 10)),
                                       "edges": maximum * 64, "first_import_attempts": maximum, "wal_bytes": maximum * maximum_wal}},
                 "pressure": {"healthy_until": (now + timedelta(seconds=40)).isoformat(), "safe": True},
                 "relays": [configured], "max_requests_per_relay": maximum, "max_wal_bytes_per_attempt": maximum_wal}
        pending = permit.with_suffix(".tmp")
        pending.write_text(json.dumps(value))
        pending.replace(permit)

    def wait_process(phase):
        found = []

        def find_process():
            for line in (root / f"{phase}-ingestor.log").read_text().splitlines():
                try:
                    frame = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if frame.get("msg") == "contact_list_crawl_waiting_for_pilot_lease":
                    found.append(frame["process"])
                    return True
            return False

        wait_for(find_process, "crawler permit process")
        assert len(found[0]) == 32
        return found[0]

    def seed_crawler(event):
        sql(f"INSERT INTO profile_public_stats(pubkey,recent_activity_at,derivation_version) "
            f"VALUES ({quote(event['pubkey'])},{event['created_at']},1)")

    def applied(event):
        owner, target, event_id = map(quote, (event["pubkey"], event["tags"][0][1], event["id"]))
        return sql(f"SELECT EXISTS(SELECT FROM follower_edges WHERE follower_pubkey={owner} AND followed_pubkey={target} "
                   f"AND source_event_id={event_id}) AND EXISTS(SELECT FROM contact_list_crawl WHERE pubkey={owner} "
                   f"AND expansion_event_id={event_id} AND lease_token IS NULL) "
                   f"AND NOT EXISTS(SELECT FROM follower_gain_events WHERE follower_pubkey={owner}) "
                   f"AND NOT EXISTS(SELECT FROM follower_loss_events WHERE follower_pubkey={owner})") == "t"

    assert sql("SELECT canonical_closed_before FROM lifecycle_policy_state") == "0"
    first, second, third = fixture["crawl"]
    seed_crawler(first)
    with live_roles(directory, commit, crawl_env, root, "crawler-canary"):
        previous = wait_process("crawler-canary")
        grant(previous, 1, first["pubkey"])
        wait_for(lambda: applied(first), "one-author crawler snapshot without synthetic transitions")

    seed_crawler(second)
    with live_roles(directory, commit, crawl_env, root, "crawler-adaptive"):
        process = wait_process("crawler-adaptive")
        assert process != previous and not applied(second), "a previous canary permit survived process restart"
        grant(process, 2)
        wait_for(lambda: applied(second), "initial adaptive crawler snapshot")
        grant(process, 2, extension=120)
        seed_crawler(third)
        wait_for(lambda: applied(third), "renewed adaptive crawler snapshot")
    assert sql("SELECT count(*) FROM jobs WHERE job_type='contact_crawl_first_import' AND status='succeeded'") == "3"
    print(json.dumps({"phase": "crawler", "canary": 1, "adaptive": 2, "renewed": True, "stale_permit_rejected": True,
                      "synthetic_transitions": 0, "closed_frontier": 0}, sort_keys=True))


@contextmanager
def pressure_lease(root, system_id):
    # The fixture filesystem supplies a bounded logical statfs allowance. It
    # does not stand in for the production host's physical free-space receipt.
    directory = root / "capacity"
    directory.mkdir()
    subprocess.run(["sudo", "mount", "-t", "tmpfs", "-o",
                    f"size=110G,uid={os.getuid()},gid={os.getgid()},mode=0700", "tmpfs", directory],
                   check=True)
    device = directory.stat().st_dev
    mount_id = f"{os.major(device)}:{os.minor(device)}"
    lease = directory / "admission.json"
    allowed, stop = threading.Event(), threading.Event()

    def write():
        pending = lease.with_suffix(".tmp")
        pending.write_text(json.dumps({"epoch": "lifecycle-minimum-ci", "mount_id": mount_id,
                                      "postgres_system_id": system_id, "allow": allowed.is_set(),
                                      "observed_at": datetime.now(timezone.utc).isoformat()}))
        pending.chmod(0o600)
        pending.replace(lease)

    def publish():
        while not stop.wait(0.5):
            write()

    write()
    publisher = threading.Thread(target=publish, daemon=True)
    publisher.start()
    try:
        yield dict(NOSTRMASH_DATASET_EPOCH="lifecycle-minimum-ci", INGESTOR_ADMISSION_MOUNT=str(directory),
                   INGESTOR_ADMISSION_MOUNT_ID=mount_id, INGESTOR_ADMISSION_PG_SYSTEM_ID=system_id,
                   INGESTOR_CONTINUOUS_ADMISSION=str(lease), INGESTOR_CONTINUOUS_MAX_WRITES="1",
                   INGESTOR_CONTINUOUS_ATTEMPTS_PER_SECOND="10", INGESTOR_DYNAMIC_RELAY_SLOTS="2"), allowed
    finally:
        stop.set()
        publisher.join()
        subprocess.run(["sudo", "umount", directory], check=True)


def verify_positive_serving(dirs, commits, root):
    psql = ["docker", "exec", "-i", os.environ["FIXTURE_POSTGRES"], "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
            "-U", "nostrmash", "-d", "nostrmash"]

    def sql(statement):
        return subprocess.check_output(psql + ["-c", statement], text=True, timeout=8).strip()

    address = "11.77.0.2"
    cert, key = root / "relay.crt", root / "relay.key"
    subprocess.run(["openssl", "req", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", "1",
                    "-subj", "/CN=lifecycle-minimum-fixture", "-addext", f"subjectAltName=IP:{address}",
                    "-keyout", key, "-out", cert], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(["sudo", "ip", "addr", "add", address + "/32", "dev", "lo"], check=True)
    fixture_path = root / "active-relay.json"
    helper = root / "lifecycle-serving-fixture"
    relay_env = dict(os.environ, LIFECYCLE_FIXTURE_ADDRESS=address, LIFECYCLE_FIXTURE_CERT=str(cert),
                     LIFECYCLE_FIXTURE_KEY=str(key))
    relay = None
    try:
        subprocess.run(["go", "build", "-o", helper, "./scripts/lifecycle_serving_fixture"], check=True, timeout=120)
        relay = subprocess.Popen([helper, fixture_path], env=relay_env)
        wait_for(fixture_path.exists, "isolated Nostr relay", timeout=6)
        fixture = json.loads(fixture_path.read_text())
        configured, dynamic, lookup = (fixture["relay"] + "/" + lane for lane in ("configured", "dynamic", "lookup"))
        private = "wss://lifecycle-private.invalid:19078/forbidden"
        seed = fixture["note"]["pubkey"]
        subprocess.run(psql, input=Path("scripts/ops/bootstrap-runtime-role.sql").read_text(), text=True, check=True, timeout=8)
        sql("ALTER ROLE nostrmash_runtime PASSWORD 'fixture-only-serving-role'; "
            f"INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed) VALUES ({quote(seed)},0,true); "
            "INSERT INTO relay_registry(url_key,normalized_url,manual_policy,admission_state,last_probe_status,last_eose_ok,last_probe_at) VALUES "
            f"({quote(dynamic)},{quote(dynamic)},'pinned','active','ok',true,now()),"
            f"({quote(private)},{quote(private)},'pinned','active','ok',true,now());")
        assert sql("SELECT NOT has_table_privilege('nostrmash_runtime','lifecycle_policy_state','UPDATE') AND "
                   "NOT has_table_privilege('nostrmash_runtime','lifecycle_evidence_receipts','INSERT') AND "
                   "NOT has_function_privilege('nostrmash_runtime','lifecycle_bind_active_writer(bigint,text)','EXECUTE')") == "t"
        pin = sql("SELECT p.digest FROM lifecycle_policy_state s JOIN lifecycle_policy_generations p "
                  "ON p.generation=s.proposed_generation WHERE s.active_generation=0 AND p.generation=1")
        assert pin == "97325861bdbecc47f3e318842946f0305ee3d84237e4f67d77e924adbd3c7a62"
        transition_sql = Path("scripts/ops/change-lifecycle-authority.sql").read_text()

        def transition(activate, *, interrupt=False):
            statement = transition_sql.removesuffix("COMMIT;\n") if interrupt else transition_sql
            result = subprocess.run(psql + ["-v", f"activate={str(activate).lower()}", "-v", "generation=1",
                                            "-v", f"digest={pin}"], input=statement, capture_output=True,
                                    text=True, timeout=12)
            if result.returncode:
                raise RuntimeError(result.stderr)
            return result.stdout.strip()

        manifest = Path("docs/design/lifecycle/balanced-minimum-review.json").read_text()
        socket_dir = root / "socket"
        socket_dir.mkdir(mode=0o700)
        socket_path = socket_dir / "admit.sock"
        common = dict(DATABASE_URL="postgres://nostrmash_runtime:fixture-only-serving-role@127.0.0.1:5432/nostrmash?sslmode=disable",
                      SSL_CERT_FILE=str(cert), INGESTOR_MODE="live", INGESTOR_TRUST_GATE_MODE="trusted_only",
                      TRUST_ENABLE_COMPACT_RANKING="true", INGESTOR_TRUST_FETCH_ENABLED="false",
                      INGESTOR_AUTHOR_METADATA_DISCOVERY_ENABLED="false", INGESTOR_ACCOUNT_OBSERVATION_ENABLED="false",
                      TRUST_SEED_PUBKEYS=seed, RELAY_REGISTRY_ENABLED="true", RELAY_REGISTRY_ALLOW_PRIVATE_NETWORK="false",
                      RELAY_REGISTRY_RECONCILE_POLL_INTERVAL="1s", INGESTOR_RELAY_URLS=configured,
                      INGESTOR_RELAY_ALLOWLIST=configured, INGESTOR_RELAY_REQUIRE_TLS="true",
                      API_RELAY_FALLBACK_ENABLED="true", API_RELAY_FALLBACK_READ_ONLY="true",
                      API_RELAY_FALLBACK_USE_REGISTRY="false", API_RELAY_FALLBACK_MAX_FANOUT="1",
                      API_RELAY_FALLBACK_URLS=configured, API_RELAY_FALLBACK_PROFILE_URLS=lookup,
                      NOSTRMASH_PROFILE_ADMISSION_SOCKET=str(socket_path), NOSTRMASH_EVENT_ADMISSION_ENABLED="true",
                      NOSTRMASH_THREAD_ADMISSION_ENABLED="true")
        active = dict(NOSTRMASH_LIFECYCLE_POLICY=manifest, NOSTRMASH_LIFECYCLE_EXPECTED_DIGEST=pin)

        def exact_note(name):
            signed = fixture[name]
            returned = json.loads(fetch("api", f"/api/v1/events/{signed['id']}"))["event"]
            assert all(returned.get(key) == value for key, value in signed.items()), f"{name} lost signed fields"

        ids = {name: quote(event["id"]) for name, event in fixture.items() if isinstance(event, dict)}
        target = quote(fixture["contact"]["tags"][0][1])

        def seen(event_id, relay_url):
            return sql(f"SELECT EXISTS(SELECT FROM event_relays WHERE event_id={event_id} AND relay_url={quote(relay_url)})") == "t"

        with pressure_lease(root, sql("SELECT system_identifier::text FROM pg_control_system()")) as (guard, allowed):
            common |= guard
            with live_roles(dirs["old"], commits["old"], common, root, "legacy-live"):
                time.sleep(1.5)
                assert not seen(ids["legacy"], configured), "denied lease let intake proceed"
                allowed.set()
                wait_for(lambda: seen(ids["legacy"], configured), "actual Legacy signed intake")
                exact_note("legacy")
                wait_for(lambda: sql(f"SELECT count(*) FROM ingest_checkpoints WHERE relay_url={quote(configured)} "
                                     "AND filter_group='default_v1' AND since IS NOT NULL") == "1", "Legacy mixed cursor")
            overlap_time = fixture["overlap"]["created_at"]
            assert sql(f"SELECT since > {overlap_time}+60 FROM ingest_checkpoints WHERE relay_url={quote(configured)} "
                       "AND filter_group='default_v1'") == "t"
            assert transition(True, interrupt=True).startswith("1|")
            assert sql("SELECT active_generation FROM lifecycle_policy_state") == "0", "interrupted transition committed"
            assert sql("SELECT count(*) FROM pg_trigger WHERE tgname='lifecycle_write_barrier' AND tgenabled='O'") == "0"
            assert transition(True).startswith("1|")
            unfenced = subprocess.run(psql + ["-c", "SET ROLE nostrmash_runtime; UPDATE events SET content=content WHERE false"],
                                      capture_output=True, text=True, timeout=8)
            assert unfenced.returncode != 0 and "unbound or stale lifecycle writer" in unfenced.stderr
            blocked_authority = subprocess.run(psql + ["-c", "SET ROLE nostrmash_runtime; UPDATE lifecycle_policy_state SET active_generation=0"],
                                               capture_output=True, text=True, timeout=8)
            assert blocked_authority.returncode != 0 and "permission denied" in blocked_authority.stderr
            (root / "balanced-cut").touch()
            directory, commit = dirs["staged"], commits["staged"]
            try:
                with live_roles(directory, commit, common | active, root, "balanced-live"):
                    caps = json.loads(fetch("api", "/api/v1/capabilities"))
                    assert (caps["applied_policy"], caps["generation"]) == ("balanced", 1)
                    wait_for(lambda: seen(ids["overlap"], configured) and seen(ids["contact"], dynamic),
                             "first-cut overlap and guarded dynamic signed intake")
                    wait_for(lambda: sql(f"SELECT count(*) FROM kind_census_events WHERE event_id IN "
                                         f"({ids['census']},{ids['census_older']})") == "2", "independent census overlap")
                    wait_for(lambda: sql(f"SELECT EXISTS(SELECT FROM follower_edges WHERE source_event_id={ids['contact']} "
                                         f"AND follower_pubkey={quote(seed)} AND followed_pubkey={target})") == "t",
                             "directed worker projection")
                    wait_for(socket_path.is_socket, "actual admission socket")
                    assert stat.S_IMODE(socket_path.stat().st_mode) == 0o600
                    wait_for(lambda: sql(f"SELECT coalesce(last_error,'') FROM ingest_checkpoints WHERE relay_url={quote(private)} "
                                         "AND filter_group<>'default_v1'").find("not publicly routable") >= 0,
                             "guarded private relay denial")
                    exact_note("overlap")
                    batch = urllib.request.Request(f"http://127.0.0.1:{PORTS['api']}/api/v1/events/batch",
                                                   data=json.dumps({"ids": [fixture["exact"]["id"], fixture["rejected"]["id"]]}).encode(),
                                                   headers={"Content-Type": "application/json"})
                    with urllib.request.urlopen(batch, timeout=4) as response:
                        result = json.load(response)
                    assert [event["id"] for event in result["events"]] == [fixture["exact"]["id"]], result
                    assert result["missing"] == [fixture["rejected"]["id"]], result
                    assert not seen(ids["exact"], configured), "read-only batch persisted a relay observation"
                    exact_note("exact")
                    assert seen(ids["exact"], configured), "guarded exact reply did not commit relay evidence"
                    time.sleep(1.2)
                    profile = json.loads(fetch("api", f"/api/v1/profiles/{seed}"))
                    assert profile["profile"]["name"] == "guarded profile", profile
                    wait_for(lambda: seen(ids["profile"], lookup), "guarded profile persistence")
                    time.sleep(1.2)
                    thread = json.loads(fetch("api", f"/api/v1/threads/{fixture['reply']['id']}"))
                    assert fixture["ancestor"]["id"] in json.dumps(thread), thread
                    assert "2" * 64 in thread["missing_ancestor_ids"], thread
                    assert seen(ids["ancestor"], configured), "guarded ancestor did not persist"
                    try:
                        exact_note("rejected")
                    except HTTPError as err:
                        assert err.code == 404, err
                    else:
                        raise AssertionError("an expired signed note passed admission")
                    assert not seen(ids["rejected"], configured)
                    subprocess.run([helper, fixture_path, f"ws://127.0.0.1:{PORTS['api']}/primal/ws/v1"], check=True, timeout=12)
                    exact_note("publication")

                progress = ("SELECT coalesce(json_agg(row_to_json(c) ORDER BY relay_url,filter_group)::text,'[]') FROM "
                            "(SELECT relay_url,filter_group,since,eose_since FROM ingest_checkpoints WHERE mode='live' "
                            f"AND relay_url IN ({quote(configured)},{quote(dynamic)}) AND filter_group<>'default_v1') c")
                before = json.loads(sql(progress))
                assert len(before) == 4 and all(row["eose_since"] is not None for row in before), before
                assert sum(row["since"] is not None for row in before) == 3, before
                stopped_at = quote(sql("SELECT clock_timestamp()::text"))
                with live_roles(directory, commit, common | active, root, "balanced-reconnect"):
                    wait_for(lambda: sql("SELECT count(DISTINCT relay_url) FROM ingest_checkpoints WHERE mode='live' "
                                         f"AND relay_url IN ({quote(configured)},{quote(dynamic)}) "
                                         f"AND status='healthy' AND last_connected_at>{stopped_at}::timestamptz") == "2",
                             "new guarded connections on both configured and dynamic relays")
                    exact_note("publication")
                after = json.loads(sql(progress))
                assert [(row["relay_url"], row["filter_group"], row["since"]) for row in after] == [
                    (row["relay_url"], row["filter_group"], row["since"]) for row in before], (before, after)
                print(json.dumps({"phase": "positive_serving", "generation": 1, "roles": list(ROLES),
                                  "checkpoints": len(before), "lease_denial": True, "private_dial_denied": True,
                                  "first_cut_overlap": True, "guarded_socket": True, "reconnect": True,
                                  "primal_local_commit": True}, sort_keys=True))
                verify_live_crawler(sql, fixture, configured, directory, commit, common | active, root)
                subprocess.run(["bash", "scripts/ops/rehearse-lifecycle-minimum-restore.sh", os.environ["FIXTURE_POSTGRES"]],
                               env=os.environ | {"LIFECYCLE_RESTORE_EXPECTED_GENERATION": "1"}, check=True, timeout=120)
            finally:
                assert transition(False).startswith("0||")
            assert sql("SELECT active_generation FROM lifecycle_policy_state") == "0"
            with live_roles(dirs["old"], commits["old"], common, root, "exact-live-rollback"):
                assert json.loads(fetch("api", "/api/v1/capabilities"))["applied_policy"] == "legacy"
                exact_note("legacy")
                exact_note("publication")

            # Simulate a closed cutoff in the disposable fixture, with no
            # destructive job. Real aged expiry is covered separately below.
            assert transition(True).startswith("1|")
            cutoff = fixture["closed"]["created_at"] + 86400
            sql(f"UPDATE lifecycle_policy_state SET canonical_closed_before={cutoff}")
            try:
                with live_roles(directory, commit, common | active, root, "closed-read-through"):
                    wait_for(socket_path.is_socket, "restarted guarded admission socket")
                    thread = json.loads(fetch("api", f"/api/v1/threads/{fixture['closed']['id']}"))
                    assert thread["coverage"] == "partial" and thread["read_through_event_ids"] == [fixture["closed"]["id"]], thread
                    assert thread["event"]["sig"] == fixture["closed"]["sig"], thread
                    assert thread["missing_ancestor_ids"] == ["3" * 64], thread
                    assert sql(f"SELECT count(*) FROM events WHERE id={ids['closed']}") == "0"
                    exact_note("closed")
            finally:
                assert transition(False) == f"0||{cutoff}"
            with live_roles(directory, commit, common, root, "frontier-aware-legacy"):
                assert json.loads(fetch("api", "/api/v1/capabilities"))["applied_policy"] == "legacy"
                exact_note("closed")
                assert sql(f"SELECT count(*) FROM events WHERE id={ids['closed']}") == "0"
    finally:
        if relay is not None:
            relay.terminate()
            relay.wait(timeout=5)
        subprocess.run(["sudo", "ip", "addr", "del", address + "/32", "dev", "lo"], check=True)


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
        verify_activation_hold(dirs)
        verify_positive_serving(dirs, commits, root)


if __name__ == "__main__":
    main()
