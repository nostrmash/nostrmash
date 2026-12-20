#!/usr/bin/env python3
"""Single host owner of bounded, one-use contact crawl permits."""
import argparse
import concurrent.futures
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import re
import runpy
import stat
import subprocess
import tempfile
import time

HERE = Path(__file__).resolve().parent
observer = runpy.run_path(str(HERE / "crawl-pilot-observer.py"))
readback = runpy.run_path(str(HERE / "production-readback.py"))
DIGEST = "97325861bdbecc47f3e318842946f0305ee3d84237e4f67d77e924adbd3c7a62"
RELAY = "wss://relay.primal.net"
WAL = 512 << 20
CUSTODY = 32 << 20
LIMITS = dict(min_free_bytes=120_000_000_000, max_retained_wal_bytes=8_500_000_000,
              max_generated_wal_bytes_per_second=32_000_000)
MAX_CURSOR = 9223372036854775807
LANES = ("first", "first", "refresh")
UTC = dt.timezone.utc


def require(condition):
    if not condition:
        raise ValueError("unverified crawl control")


def save(path, data):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as file:
        temporary = Path(file.name)
        try:
            json.dump(data, file, sort_keys=True, allow_nan=False)
            file.flush()
            os.fsync(file.fileno())
            os.replace(temporary, path)
            descriptor = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        finally:
            temporary.unlink(missing_ok=True)


def initial(identity):
    return dict(identity=identity, turn=0, pending=None, window=[], cursor={}, recent={},
                totals={"first": {}, "refresh": {}}, retry=0, ready_at=0, last=0, halt=False)


def increment(state, lane, **values):
    totals = state["totals"][lane]
    for key, value in values.items():
        totals[key] = totals.get(key, 0) + value


def choose(state, now, normal, outstanding):
    require(now >= state["last"])
    state["window"] = [i for i in state["window"] if i["at"] > now - 3600]
    state["recent"] = {k: v for k, v in state["recent"].items() if v > now}
    if state["halt"] or state["pending"] or now < max(state["retry"], state["ready_at"]):
        return None
    # Charge every opportunity at its full reservation for the rolling count,
    # including abandoned attempts. Separately bound observed cluster usage.
    window = state["window"]
    if len(window) >= 60 or sum(i["cluster"] for i in window) + WAL > 8 << 30:
        return None
    for _ in LANES:
        lane = LANES[state["turn"] % len(LANES)]
        state["turn"] += 1
        if lane == "refresh" and outstanding >= 32:
            continue
        if not normal and state["totals"][lane].get("funded", 0) >= (3 if lane == "refresh" else 8):
            continue
        return lane
    return None


def fund(state, lane, author, now):
    require(not state["pending"] and re.fullmatch("[0-9a-f]{64}", author))
    state["pending"] = dict(lane=lane, author=author, phase="selected", at=now)
    state["last"] = now
    state["ready_at"] = now + 30
    state["window"].append(dict(at=now, cluster=WAL))
    increment(state, lane, funded=1)
    if lane == "refresh":
        state["recent"][author] = now + 3600
        increment(state, lane, preflight_reserved=1)


def settle(state, status, db, now):
    p = state["pending"]
    lane = p["lane"]
    if db["active"]:
        return False
    if p["phase"] == "selected":
        # The preflight is read-only. Never replay a possibly sent request.
        if lane == "refresh" and "outcome" not in p:
            state["retry"] = max(state["retry"], now + 600)
            increment(state, lane, preflight_unknown=1)
        state["window"][-1]["cluster"] = 0
    else:
        last = status["last"]
        exact = last["process"] == p["nonce"]
        if not exact and now < p["expires"] + 2:
            return False
        wal = db["wal"] - p["start"]
        require(wal >= 0)
        state["window"][-1]["cluster"] = wal
        if exact:
            count = last["requests"]
            require(status["ready"] != p["nonce"] and type(count) is int and count in (0, 1))
            require(0 <= last["response_bytes"] <= 3 << 20 and last["targets"] >= 0)
            require(not db["job"] or count == 1)
            state["retry"] = max(state["retry"], last["retry_until"])
            increment(state, lane, requests=count, response_bytes=last["response_bytes"],
                      complete=int(last["complete"]), signed=int(last["signed_bytes"] > 0),
                      byte_rejections=int(last["signed_bytes"] > 24576),
                      edge_rejections=int(last["targets"] > 64), observed_targets=last["targets"])
        else:
            # Lost acknowledgement after ingestor failure. Charge the attempt
            # in full. No inference about a miss or a signed result.
            increment(state, lane, unknown=1)
            state["retry"] = max(state["retry"], now + 600)
        if db["job"] and not db["matched"]:
            state["halt"] = True
        if db["checkpoint"]:
            require(db["matched"])
            increment(state, lane, checkpoints=1)
        held = db["custody"]
        if held not in (0, CUSTODY) or (held and lane != "refresh") or (
                lane == "refresh" and db["checkpoint"] and held != CUSTODY):
            state["halt"] = True
        increment(state, lane, cluster_wal=wal, released_wal=max(0, WAL-wal),
                  custody_held=held, custody_released=(CUSTODY if lane == "refresh" else 0)-held)
        state["halt"] |= wal > WAL
    state["last"] = now
    state["pending"] = None
    return True


def sql(cfg, name, **values):
    cmd = ["docker", "exec", "-i", "--env", "PGOPTIONS=-c default_transaction_read_only=on",
           cfg["postgres"], "sh", "-ec",
           'exec psql -XAtq -v ON_ERROR_STOP=1 -U "${POSTGRES_USER:-postgres}" -d "${POSTGRES_DB:-postgres}" "$@"',
           "psql", "-v", "generation=1", "-v", "digest=" + DIGEST]
    for key, value in values.items():
        cmd.extend(["-v", f"{key}={value}"])
    result = subprocess.run(cmd, input=(HERE / name).read_bytes(), capture_output=True, timeout=3, check=True)
    require(len(result.stdout) <= 32768)
    return json.loads(result.stdout)


def snapshot(cfg, p):
    db = sql(cfg, "crawl-settlement.sql", nonce=p.get("nonce", ""), author=p.get("author", ""),
             previous=p.get("previous", ""), candidate=p.get("candidate", ""))
    require(db["system"] == str(cfg["postgres_system_id"]) and db["held_bytes"] <= 32*CUSTODY
            and db["outstanding"] <= 32)
    return db


def read_status(cfg):
    raw = readback["docker"]("exec", cfg["ingestor"], "cat", "/tmp/nostrmash-crawl-status.json")
    require(len(raw) < 2048)
    status = json.loads(raw)
    require(re.fullmatch("[0-9a-f]{32}", status["ready"]))
    return status


def select(cfg, state, lane):
    cursor = state["cursor"].get(lane) or {}
    if lane == "first":
        turn = state["totals"]["first"].get("funded", 0) % 4
        page = sql(cfg, "select-crawl-first.sql", before_time=cursor.get("at", MAX_CURSOR),
                   after_id=cursor.get("id", ""),
                   prefer_small=turn != 3, prefer_retry=turn == 2)
    else:
        page = sql(cfg, "select-crawl-refresh-target.sql", after_created=cursor.get("created_at", MAX_CURSOR),
                   after_id=cursor.get("event_id", ""), recent=json.dumps(list(state["recent"])))
    state["cursor"][lane] = page["next"]
    return page


def preflight(cfg, state, page):
    p = state["pending"]
    result = subprocess.run([cfg["preflight"]], input=json.dumps(page).encode(),
                            capture_output=True, timeout=8, check=True)
    receipt = json.loads(result.stdout)
    require(receipt["requests"] == 1 and receipt["relay"] == RELAY and
            0 <= receipt["response_bytes"] <= 192 << 10)
    p["outcome"] = receipt["outcome"]
    require(p["outcome"] in ("partial", "no_signed_source", "no_successor",
                             "successor_outside_budget", "qualified"))
    increment(state, "refresh", preflight=1, preflight_bytes=receipt["response_bytes"],
              **{"preflight_"+p["outcome"]: 1})
    if p["outcome"] == "partial":
        state["retry"] = time.time() + max(600, receipt.get("retry_after_seconds", 0))
    if p["outcome"] != "qualified":
        return False
    require(receipt["author"] == p["author"] and receipt["predecessor_event_id"] == page["candidate"]["event_id"]
            and re.fullmatch("[0-9a-f]{64}", receipt["candidate_event_id"]))
    p.update(previous=receipt["predecessor_event_id"], candidate=receipt["candidate_event_id"])
    return True


def permit(p):
    amount = CUSTODY if p["lane"] == "refresh" else 0
    data = dict(mode="bounded_refresh_v1" if amount else "first_import_v2", single_use=True,
                author=p["author"], relays=[RELAY], max_requests_per_relay=1, max_wal_bytes_per_attempt=WAL,
                lease=dict(process=p["nonce"], expires_at=dt.datetime.fromtimestamp(p["expires"], UTC).isoformat(),
                           maximum=dict(authors=1, requests=1, bytes=(3 << 20)+(64 << 10),
                                        edges=64, first_import_attempts=1, wal_bytes=WAL+amount)))
    if amount:
        data.update(predecessor_event_id=p["previous"], candidate_event_id=p["candidate"],
                    retirement_wal_bytes=amount)
    return data


def verify_release(cfg):
    roles = readback["report"](cfg["project"])
    for row in roles:
        require(row.get("health") == "healthy")
        if row["role"] not in ("edge", "meilisearch"):
            require(row["source"] == cfg["revision"])
    ids = readback["docker"]("ps", "-q", "--filter", "label=com.docker.compose.project="+cfg["project"],
                             "--filter", "label=com.docker.compose.service=ingestor").splitlines()
    require(len(ids) == 1 and re.fullmatch("[0-9a-f]{12}", ids[0]))
    cfg["ingestor"] = ids[0]


def lease_ok(cfg):
    lease = json.loads(Path(cfg["lease"]).read_bytes())
    age = time.time() - dt.datetime.fromisoformat(lease["observed_at"].replace("Z", "+00:00")).timestamp()
    return (lease["allow"] is True and 0 <= age < 15 and
            all(str(lease[k]) == str(cfg[k]) for k in ("epoch", "mount_id", "postgres_system_id")))


class Runner:
    def __init__(self, cfg, path, state):
        self.cfg, self.path, self.state = cfg, path, state
        self.output = Path(cfg["permit"])
        self.previous = self.quiet = self.live = None
        self.paused = True
        self.checked = 0

    def revoke(self):
        self.live = None
        self.output.unlink(missing_ok=True)

    def publish(self, p):
        until = min(p["expires"], time.time()+min(10, self.checked+15-time.monotonic()))
        require(until > time.time() and lease_ok(self.cfg))
        observer["publish"](self.output, permit(p), dt.datetime.fromtimestamp(until, UTC),
                            True, self.cfg["reader_gid"])

    def pressure(self):
        cfg = self.cfg
        sample = observer["read_host_pressure"](cfg["postgres"], cfg["filesystem"])
        prev, self.previous = self.previous, sample
        if not prev or time.monotonic()-self.checked >= 15 or not lease_ok(cfg):
            self.paused, self.quiet = True, None
            return False
        failures = observer["host_failures"](prev, sample, LIMITS)
        if set(failures) - {"generated_wal"}:
            self.paused, self.quiet = True, None
            return False
        self.paused, self.quiet = observer["recoverable_wal_state"](
            prev, sample, LIMITS, failures, self.paused, self.quiet)
        return not self.paused

    def tick(self):
        cfg, state = self.cfg, self.state
        safe = self.pressure()
        p = state["pending"]
        if p:
            if not self.live:
                verify_release(cfg)
            status = read_status(cfg)
            if p["phase"] == "dispatch" and not self.live and status["ready"] == p["nonce"]:
                # Retire an unobserved, revoked grant in the receiver. This
                # inode never permits work, including during a host restart.
                observer["publish"](self.output, permit(p), dt.datetime.now(UTC), False, cfg["reader_gid"])
                return
            if (safe and self.live and status["ready"] == self.live and time.time() < p["expires"]
                    and 0 <= self.previous[2]-p["start"] < WAL):
                self.publish(p)
                return
            self.revoke()
            if p["phase"] == "dispatch" and status["ready"] == p["nonce"]:
                return
            if settle(state, status, snapshot(cfg, p), time.time()):
                save(self.path, state)
                print(json.dumps(dict(halt=state["halt"], totals=state["totals"])), flush=True)
            return
        now = time.time()
        if not safe or state["halt"] or now < max(state["retry"], state["ready_at"]):
            return
        verify_release(cfg)
        db = snapshot(cfg, {})
        if db["active"]:
            return
        lane = choose(state, now, cfg["normal"], db["outstanding"])
        if not lane:
            state["ready_at"] = now + 30
            save(self.path, state)
            return
        page = select(cfg, state, lane)
        if not page["candidate"]:
            state["ready_at"] = now + 10
            save(self.path, state)
            return
        fund(state, lane, page["candidate"]["pubkey"], now)
        save(self.path, state)
        if not self.pressure():
            return
        if lane == "refresh" and not preflight(cfg, state, page):
            save(self.path, state)
            return
        ready = read_status(cfg)["ready"]
        db = snapshot(cfg, state["pending"])
        if db["active"] or (lane == "refresh" and db["outstanding"] >= 32) or not self.pressure():
            return
        p = state["pending"]
        p.update(phase="dispatch", nonce=ready, expires=time.time()+40, start=self.previous[2])
        increment(state, lane, reserved_wal=WAL, custody_reserved=CUSTODY if lane == "refresh" else 0)
        save(self.path, state)
        self.live = ready
        self.publish(p)


def run(cfg, path, state):
    runner = Runner(cfg, path, state)
    if runner.output.exists():
        existing = json.loads(runner.output.read_bytes())
        require(state["pending"] and state["pending"].get("nonce") == existing["lease"]["process"])
    runner.revoke()

    def aggregates():
        return observer["evaluate"](cfg["checks"], lambda q: observer["query_value"](cfg["prometheus"], q))

    try:
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            check = None
            while not state["halt"]:
                if check and check.done():
                    runner.checked = start if not check.result() else 0
                    check = None
                if check is None:
                    start = time.monotonic()
                    check = pool.submit(aggregates)
                runner.tick()
                time.sleep(2)
        finally:
            runner.revoke()
            pool.shutdown(wait=False)
    finally:
        runner.revoke()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("--initialize", action="store_true", help="create ledger once without dispatch")
    args = parser.parse_args()
    os.umask(0o077)
    directory = args.config.parent
    meta = directory.lstat()
    require(stat.S_ISDIR(meta.st_mode) and meta.st_uid == os.getuid() and meta.st_mode & 0o077 == 0)
    cfg = json.loads(args.config.read_bytes())
    observer["validate_pressure_checks"](cfg)
    require(len(cfg["checks"]) >= 9 and type(cfg["normal"]) is bool and
            re.fullmatch("[a-f0-9]{40}", cfg["revision"]) and re.fullmatch("[a-f0-9]{12}", cfg["ingestor"]))
    require(Path(cfg["permit"]) == Path("/var/lib/nostrmash/contact-crawl/permit.json"))
    dev = Path(cfg["filesystem"]).stat().st_dev
    require(f"{os.major(dev)}:{os.minor(dev)}" == cfg["mount_id"])
    path = directory / "ledger.json"
    identity = [cfg[k] for k in ("project", "postgres_system_id", "epoch", "mount_id")]
    with (directory / "crawl.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.initialize:
            require(not path.exists() and not cfg["normal"] and not Path(cfg["permit"]).exists())
            save(path, initial(identity))
            return
        state = json.loads(path.read_bytes())
        require(state["identity"] == identity)
        run(cfg, path, state)


if __name__ == "__main__":
    try:
        main()
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as err:
        raise SystemExit(f"Crawl held ({type(err).__name__})") from None
