#!/usr/bin/env python3
"""Exercise the actual ingestor, worker, permit observer and PostgreSQL on CI."""

import base64
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import struct
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[2]
IMAGE = "nostrmash:crawl-pilot-assembly"
FIXTURE_PATH = ROOT / "internal/ingestor/runtime/testdata/contact-crawl-events.json"
EVENT = json.loads(FIXTURE_PATH.read_text())["synthetic"]["prior"]
AUTHOR, EVENT_ID = EVENT["pubkey"], EVENT["id"]
SECOND = "d" * 64
CRAWL_JOB = "contact_crawl_first_import"
HEALTHY = threading.Event()
HEALTHY.set()
REQUESTS = []
REQUEST_LOCK = threading.Lock()


def command(*args, expected=0, **kwargs):
    result = subprocess.run(args, cwd=ROOT, text=True, capture_output=True, timeout=30, **kwargs)
    if result.returncode != expected:
        # Never include arguments because the environment uses a disposable DSN.
        raise RuntimeError(f"{args[0]} exited {result.returncode}: {result.stderr}\n{result.stdout}")
    return result.stdout.strip()


def query(sql):
    return command(
        "docker", "exec", os.environ["TEST_DATABASE_CONTAINER"], "psql",
        "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-U", "nostrmash", "-d", "nostrmash", "-c", sql,
    )


def await_result(label, condition, seconds=12):
    stop = time.monotonic() + seconds
    while time.monotonic() < stop:
        value = condition()
        if value:
            return value
        time.sleep(0.20)
    raise AssertionError(f"timed out waiting for {label}")


class QuietHandler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass


class Prometheus(QuietHandler):
    def do_GET(self):
        value = int(HEALTHY.is_set()) if "query=healthy" in self.path else 0
        body = json.dumps({
            "status": "success",
            "data": {"resultType": "vector", "result": [{"value": [time.time(), str(value)]}]},
        }).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class Relay(QuietHandler):
    protocol_version = "HTTP/1.1"

    def send_frame(self, data, opcode=1):
        header = (
            struct.pack("!BB", 0x80 | opcode, len(data))
            if len(data) < 126
            else struct.pack("!BBH", 0x80 | opcode, 126, len(data))
        )
        self.wfile.write(header + data)
        self.wfile.flush()

    def send_message(self, data):
        self.send_frame(json.dumps(data).encode())

    def do_GET(self):
        self.close_connection = True
        key = self.headers.get("Sec-WebSocket-Key")
        if not key:
            self.send_error(404)
            return
        accepted = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest())
        self.send_response(101)
        self.send_header("Upgrade", "websocket")
        self.send_header("Connection", "Upgrade")
        self.send_header("Sec-WebSocket-Accept", accepted.decode())
        self.end_headers()
        self.connection.settimeout(8)
        try:
            while header := self.rfile.read(2):
                size = header[1] & 127
                if size == 126:
                    size = struct.unpack("!H", self.rfile.read(2))[0]
                elif size == 127:
                    size = struct.unpack("!Q", self.rfile.read(8))[0]
                if not header[1] & 128 or size > 1 << 20:
                    return
                mask = self.rfile.read(4)
                data = bytes(byte ^ mask[i % 4] for i, byte in enumerate(self.rfile.read(size)))
                opcode = header[0] & 15
                if opcode == 8:
                    return
                if opcode == 9:
                    self.send_frame(data, opcode=10)
                if opcode != 1:
                    continue
                message = json.loads(data)
                if message[0] != "REQ":
                    continue
                subscription = message[1]
                for filters in message[2:]:
                    if filters.get("kinds") != [3] or filters.get("limit") != 1 or len(filters.get("authors", [])) != 1:
                        continue
                    author = filters["authors"][0]
                    with REQUEST_LOCK:
                        REQUESTS.append(author)
                    if author == AUTHOR:
                        self.send_message(["EVENT", subscription, EVENT])
                self.send_message(["EOSE", subscription])
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            return


def start_server(handler):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def available_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def fixture(directory, relay, prometheus):
    controls = directory / "permit"
    controls.mkdir(mode=0o750)
    config_path = directory / "compose.json"
    ingestor_port = available_port()
    worker_port = available_port()
    relay_url = f"ws://127.0.0.1:{relay.server_port}"
    database_url = os.environ["TEST_DATABASE_URL"]
    assert re.fullmatch(r"[a-f0-9]{64}", AUTHOR) and re.fullmatch(r"[a-f0-9]{64}", EVENT_ID)
    assert database_url.startswith("postgres://nostrmash:nostrmash@127.0.0.1:5432/nostrmash?")
    shared = {
        "DATABASE_URL": database_url,
        "MIGRATE_ON_BOOT": "false",
        "ENVIRONMENT": "development",
        "MEILI_ENABLED": "false",
        "RELAY_REGISTRY_ENABLED": "false",
    }

    def service(name, port, settings):
        return {
            "image": IMAGE,
            "network_mode": "host",
            "command": [f"/app/{name}"],
            "environment": {**shared, "METRICS_ADDR": f"127.0.0.1:{port}", **settings},
        }

    config_path.write_text(json.dumps({"services": {
        "ingestor": service("ingestor", ingestor_port, {
            "INGESTOR_MODE": "live",
            "INGESTOR_RELAY_URLS": relay_url,
            "INGESTOR_RELAY_ALLOWLIST": relay_url,
            "INGESTOR_RELAY_REQUIRE_TLS": "false",
            "INGESTOR_CONTACT_CRAWL_RELAY_ALLOWLIST": relay_url,
            "INGESTOR_CONTACT_CRAWL_ENABLED": "true",
            "INGESTOR_CONTACT_CRAWL_INTERVAL": "1s",
            "INGESTOR_CONTACT_CRAWL_BATCH_SIZE": "1",
            "INGESTOR_CONTACT_CRAWL_MAX_RELAYS_PER_PUBKEY": "1",
            "INGESTOR_TRUST_FETCH_ENABLED": "false",
            "INGESTOR_AUTHOR_METADATA_DISCOVERY_ENABLED": "false",
            "INGESTOR_ACCOUNT_OBSERVATION_ENABLED": "false",
            "INGESTOR_BACKFILL_ENABLED": "false",
        }),
        "worker": service("worker", worker_port, {
            "WORKER_CONCURRENCY": "1",
            "WORKER_LIVE_CONCURRENCY": "0",
            "WORKER_BACKFILL_CONCURRENCY": "1",
        }),
    }}))
    env = {**os.environ, "NOSTRMASH_CRAWL_PILOT_CONTROL_DIR": str(controls),
           "NOSTRMASH_CRAWL_PILOT_READER_GID": str(os.getgid())}

    def compose(*args):
        return command("docker", "compose", "-p", "crawl-pilot-assembly",
                       "-f", str(config_path), "-f", str(ROOT / "docker-compose.crawl-pilot.yml"),
                       *args, env=env)

    def process_ids():
        return re.findall(
            r'"msg":"contact_list_crawl_waiting_for_pilot_lease"[^\n]*"process":"([a-f0-9]{32})"',
            compose("logs", "--no-log-prefix", "ingestor"),
        )

    def running():
        with urlopen(f"http://127.0.0.1:{ingestor_port}/metrics", timeout=1) as response:
            return re.search(r"^nostrmash_contact_list_crawl_running 1(?:\.0)?$", response.read().decode(), re.M)

    def observe(config, safe):
        command("python3", str(ROOT / "scripts/ops/crawl-pilot-observer.py"), str(config),
                str(controls / "permit.json"), "--once", "--reader-gid", str(os.getgid()),
                expected=0 if safe else 1)

    command("docker", "run", "--rm", "--network", "host", "-e", "DATABASE_URL", IMAGE,
            "/app/migrate", env={**os.environ, "DATABASE_URL": database_url})
    query(f"""INSERT INTO contact_list_crawl (pubkey, hop, next_eligible_at)
              VALUES ('{AUTHOR}', 0, now() - interval '2 minutes'),
                     ('{SECOND}', 0, now() - interval '1 minute')""")
    paused = False
    try:
        compose("up", "-d", "worker", "ingestor")
        await_result("worker derivations", lambda: "registered_derivations_ready" in compose("logs", "worker"))
        compose("pause", "worker")
        paused = True
        first = await_result("ingestor permit identity", process_ids)[-1]
        time.sleep(1.3)
        assert not REQUESTS and query(f"SELECT count(*) FROM jobs WHERE job_type = '{CRAWL_JOB}'") == "0"
        print("Missing permit prevented any crawler request or durable job")

        expires = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=60)
        max_wal = 32 << 20
        permit = directory / "observer.json"
        permit.write_text(json.dumps({
            "prometheus": f"http://127.0.0.1:{prometheus.server_port}",
            "checks": [{"name": "synthetic_pressure", "query": "healthy", "age_query": "age",
                        "max_age_seconds": 2, "min": 1}],
            "mode": "first_import_v2",
            "relays": [relay_url],
            "max_requests_per_relay": 12,
            "max_wal_bytes_per_attempt": max_wal,
            "lease": {
                "process": first,
                "expires_at": expires.isoformat(),
                "maximum": {"authors": 12, "requests": 12, "bytes": 48 << 20, "edges": 768,
                            "first_import_attempts": 12, "wal_bytes": 12 * max_wal},
            },
        }))
        observe(permit, safe=True)
        await_result("durable first-import slot", lambda: query(
            f"SELECT status FROM jobs WHERE job_type = '{CRAWL_JOB}'"
        ) == "pending")
        assert REQUESTS == [AUTHOR]
        assert query(f"SELECT count(*) FROM events WHERE id = '{EVENT_ID}'") == "0"
        print("Real WebSocket crawl staged one signed event durably before canonical acceptance")

        HEALTHY.clear()
        observe(permit, safe=False)
        await_result("ingestor stopped after unsafe heartbeat", lambda: not running(), seconds=4)
        compose("unpause", "worker")
        paused = False
        await_result("bounded reserved job drained", lambda: query(
            f"SELECT status FROM jobs WHERE job_type = '{CRAWL_JOB}'"
        ) == "succeeded")
        actual = query(f"""SELECT (SELECT count(*) FROM events WHERE id = '{EVENT_ID}'),
                           (SELECT count(*) FROM contact_lists_latest WHERE event_id = '{EVENT_ID}'),
                           (SELECT count(*) FROM follower_edges WHERE source_event_id = '{EVENT_ID}'),
                           (SELECT found_list FROM contact_list_crawl WHERE pubkey = '{AUTHOR}'),
                           (SELECT attempts FROM contact_list_crawl WHERE pubkey = '{SECOND}')""")
        assert actual == "1|1|1|t|0", actual
        assert REQUESTS == [AUTHOR]
        print("Unsafe observer heartbeat stopped dispatch and the single pending job drained atomically")

        HEALTHY.set()
        observe(permit, safe=True)
        time.sleep(1.3)
        assert REQUESTS == [AUTHOR] and not running()
        print("A safe heartbeat did not undo the latched pressure stop")
        compose("restart", "ingestor")
        await_result("restarted ingestor new permit identity", lambda: any(pid != first for pid in process_ids()))
        time.sleep(1.3)
        assert REQUESTS == [AUTHOR] and not running()
        print("A container process restart rejected the previous process-bound grant")
    except Exception:
        print(compose("logs", "--no-log-prefix", "--tail", "20"))
        raise
    finally:
        if paused:
            compose("unpause", "worker")
        compose("down", "--timeout", "2")


def main():
    relay, prometheus = start_server(Relay), start_server(Prometheus)
    try:
        with tempfile.TemporaryDirectory(prefix="crawl-pilot-assembly-") as directory:
            fixture(Path(directory), relay, prometheus)
    finally:
        for server in (relay, prometheus):
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    main()
