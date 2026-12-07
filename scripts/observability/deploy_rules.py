"""Install and verify the versioned Prometheus rules on the monitoring host."""
import argparse
import fcntl
import json
import os
import re
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

import yaml


DIRECTORIES = {"alerts": "/etc/prometheus/alerts", "recording_rules": "/etc/prometheus/rules"}


def docker(*args, data=None):
    return subprocess.run(
        ["docker", *args], input=data, stdout=subprocess.PIPE, check=True, timeout=30
    ).stdout


def write_atomic(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        temp = Path(f.name)
        try:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
            temp.chmod(0o644)
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)


def duration_seconds(value):
    units = {"ms": .001, "s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800, "y": 31536000}
    parts = re.findall(r"(\d+)(ms|[smhdwy])", value)
    if "".join(n + unit for n, unit in parts) != value:
        raise ValueError(f"Unknown duration {value}")
    return sum(int(n) * units[unit] for n, unit in parts)


class Deployment:
    def __init__(self, source, live, container, base):
        self.container = container
        self.base = base.rstrip("/")
        self.files = {}
        self.groups = {}
        self.formatted = {}
        for folder, mount in DIRECTORIES.items():
            src = source / folder
            names = {p.name for p in src.glob("*.yml")}
            extra = {p.name for p in (live / folder).glob("*.yml")} - names
            if not names or extra:
                raise ValueError(f"{folder} has missing sources or unversioned live files {sorted(extra)}")
            for name in sorted(names):
                data = (src / name).read_bytes()
                mounted = mount + "/" + name
                self.files[live / folder / name] = (mounted, data)
                docker("exec", "-i", container, "promtool", "check", "rules", "/dev/stdin", data=data)
                for group in yaml.safe_load(data)["groups"]:
                    key = (mounted, group["name"])
                    if key in self.groups:
                        raise ValueError(f"Duplicate rule group {key}")
                    self.groups[key] = group

    def api(self, path, **params):
        with urlopen(self.base + "/api/v1/" + path + "?" + urlencode(params), timeout=5) as response:
            result = json.load(response)
        if result["status"] != "success":
            raise ValueError(f"Prometheus returned {result['status']} for {path}")
        return result["data"]

    def format_query(self, query):
        if query not in self.formatted:
            self.formatted[query] = self.api("format_query", query=query)
        return self.formatted[query]

    def verify(self):
        for path, (mounted, data) in self.files.items():
            if path.read_bytes() != data or docker("exec", self.container, "cat", mounted) != data:
                raise ValueError(f"Rule file differs at {mounted}")
        actual = {(g["file"], g["name"]): g for g in self.api("rules")["groups"]}
        if actual.keys() != self.groups.keys():
            raise ValueError(f"Loaded group differences {actual.keys() ^ self.groups.keys()}")
        total = 0
        for key, group in self.groups.items():
            got = actual[key]
            if "interval" in group and duration_seconds(group["interval"]) != got["interval"]:
                raise ValueError(f"Evaluation interval differs for {key}")
            if len(got["rules"]) != len(group["rules"]):
                raise ValueError(f"Loaded rule count differs for {key}")
            for spec, rule in zip(group["rules"], got["rules"]):
                alert = "alert" in spec
                name = spec["alert" if alert else "record"]
                if (rule["name"] != name or rule["type"] != ("alerting" if alert else "recording")
                        or self.format_query(spec["expr"]) != self.format_query(rule["query"])
                        or spec.get("labels", {}) != rule.get("labels", {})
                        or spec.get("annotations", {}) != rule.get("annotations", {})
                        or duration_seconds(spec.get("for", "0s")) != rule.get("duration", 0)
                        or duration_seconds(spec.get("keep_firing_for", "0s")) != rule.get("keepFiringFor", 0)
                        or rule.get("health") != "ok"):
                    raise ValueError(f"Loaded rule differs or is unhealthy in {key}: {name}")
                total += 1
        return total

    def reload(self):
        previous = self.api("status/runtimeinfo")["lastConfigTime"]
        docker("kill", "--signal", "HUP", self.container)
        for _ in range(30):
            state = self.api("status/runtimeinfo")
            if state["lastConfigTime"] != previous and state["reloadConfigSuccess"]:
                return
            time.sleep(1)
        raise RuntimeError("Prometheus did not confirm a successful reload")

    def apply(self):
        original = {}
        try:
            for path, (_, data) in self.files.items():
                before = path.read_bytes() if path.exists() else None
                if before != data:
                    original[path] = before
                    write_atomic(path, data)
            docker("exec", self.container, "promtool", "check", "config", "/etc/prometheus/prometheus.yml")
            self.reload()
            for attempt in range(45):
                try:
                    return self.verify()
                except ValueError:
                    if attempt == 44:
                        raise
                    time.sleep(2)
        except BaseException:
            for path, before in original.items():
                if before is None:
                    path.unlink(missing_ok=True)
                else:
                    write_atomic(path, before)
            if original:
                self.reload()
            raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path(__file__).resolve().parents[2] / "observability")
    parser.add_argument("--live-root", type=Path, default=Path("/opt/nostrmash-observability"))
    parser.add_argument("--container", default="nostrmash-observability-prometheus-1")
    parser.add_argument("--url", help="Prometheus HTTP address reachable from the host")
    parser.add_argument("--apply", action="store_true", help="install, reload and verify (default is verify only)")
    args = parser.parse_args()
    base = args.url
    if base is None:
        addresses = docker("inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}",
                           args.container).decode().split()
        base = "http://" + addresses[0] + ":9090"
    fd = os.open(args.live_root, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        deploy = Deployment(args.source, args.live_root, args.container, base)
        total = deploy.apply() if args.apply else deploy.verify()
        print(f"Verified {total} healthy rules across {len(deploy.groups)} groups")
    finally:
        os.close(fd)


if __name__ == "__main__":
    main()
