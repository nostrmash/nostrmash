"""Opt-in Docker test for the crawler's read-only permit directory."""

import datetime
import json
import os
import runpy
import shlex
import subprocess
import tempfile
import unittest
from pathlib import Path

observer = runpy.run_path(Path(__file__).with_name("crawl-pilot-observer.py"))
root = Path(__file__).resolve().parents[2]


@unittest.skipUnless(os.getenv("CRAWL_PILOT_TEST_DOCKER") == "1", "requires isolated Docker")
class PilotMountTest(unittest.TestCase):
    def test_running_container_sees_atomic_operator_replacement(self):
        with tempfile.TemporaryDirectory(prefix="crawl-permit-mount-") as directory:
            control = Path(directory) / "control"
            control.mkdir(mode=0o750)
            control.chmod(0o750)
            permit = control / "permit.json"
            fixture = Path(directory) / "fixture.yml"
            fixture.write_text(
                "services:\n"
                "  ingestor:\n"
                "    image: alpine:3.24\n"
                '    user: "65534:65534"\n'
                '    network_mode: "none"\n'
                '    command: ["sleep", "120"]\n',
                encoding="utf-8",
            )
            group = os.getgid()
            env = {
                **os.environ,
                "NOSTRMASH_CRAWL_PILOT_CONTROL_DIR": str(control),
                "NOSTRMASH_CRAWL_PILOT_READER_GID": str(group),
            }
            command = [
                "docker", "compose", "-p", f"crawl-permit-test-{os.getpid()}",
                "-f", str(fixture), "-f", str(root / "docker-compose.crawl-pilot.yml"),
            ]

            def compose(*args):
                try:
                    return subprocess.run(
                        [*command, *args], env=env, text=True, capture_output=True,
                        timeout=75, check=True,
                    ).stdout
                except subprocess.CalledProcessError as err:
                    self.fail(f"{shlex.join(err.cmd)} failed: {err.stderr}")

            configuration = json.loads(compose("config", "--format", "json"))
            mount = configuration["services"]["ingestor"]["volumes"][0]
            self.assertEqual(mount["source"], str(control))
            self.assertTrue(mount["read_only"])
            self.assertFalse(mount["bind"]["create_host_path"])

            now = datetime.datetime.now(datetime.timezone.utc)
            data = {
                "mode": "first_import_v2",
                "author": "ab" * 32,
                "lease": {"process": "mount-test"},
                "relays": ["wss://approved.example"],
                "max_requests_per_relay": 1,
                "max_wal_bytes_per_attempt": 1024,
            }
            observer["publish"](permit, data, now, True, group)
            inode = permit.stat().st_ino
            try:
                compose("up", "-d", "--quiet-pull")
                script = 'test "$(id -u)" = 65534 && cat "$INGESTOR_CONTACT_CRAWL_PILOT_FILE"'
                self.assertTrue(json.loads(compose("exec", "-T", "ingestor", "sh", "-ec", script))["pressure"]["safe"])
                observer["publish"](permit, data, now, False, group)
                self.assertNotEqual(permit.stat().st_ino, inode)
                self.assertFalse(json.loads(compose("exec", "-T", "ingestor", "sh", "-ec", script))["pressure"]["safe"])
                compose(
                    "exec", "-T", "ingestor", "sh", "-ec",
                    'test -r "$INGESTOR_CONTACT_CRAWL_PILOT_FILE" && '
                    '! touch /run/nostrmash/contact-crawl/write-probe && '
                    '! test -e /run/nostrmash/contact-crawl/write-probe',
                )
            finally:
                compose("down", "--timeout", "2")
