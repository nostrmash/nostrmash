#!/usr/bin/env python3
"""Prove kernel-enforced disk limits for native snapshot and restore on a hosted fixture."""

from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import tempfile


FIXTURE = runpy.run_path(str(Path(__file__).with_name("rehearse-meili-task-history.py")))
BOUNDARY = runpy.run_path(str(Path(__file__).with_name("verify-meili-recovery-bounds.py")))
MIB = 1024 * 1024
VOLUME_BYTES = 48 * MIB


def command(*args):
    return subprocess.check_output(args, stderr=subprocess.STDOUT, text=True, timeout=30).strip()


def free(path):
    fs = os.statvfs(path)
    return fs.f_bavail * fs.f_frsize


@contextmanager
def bounded_volume(target, backing):
    target.mkdir(mode=0o700)
    # Charge the fully allocated backing file once. The bytes written inside
    # its ext4 filesystem are a use of the reservation, not another charge.
    command("truncate", "-s", str(VOLUME_BYTES), str(backing))
    command("mkfs.ext4", "-q", "-F", "-m", "0", "-E", "nodiscard,lazy_itable_init=0,lazy_journal_init=0", str(backing))
    # Eager initialisation finishes inode and journal zeroing before allocation.
    # Linux loop zero-out can release backing extents even on a nodiscard mount.
    # Allocate holes after formatting, which can release earlier extents.
    # st_blocks may include a small extent-tree charge on the host filesystem.
    command("fallocate", "-l", str(VOLUME_BYTES), str(backing))
    assert VOLUME_BYTES <= backing.stat().st_blocks * 512 <= VOLUME_BYTES + MIB
    command("sudo", "mount", "-o", "loop,nosuid,nodev,noexec,nodiscard", str(backing), str(target))
    try:
        command("sudo", "chown", f"{os.getuid()}:{os.getgid()}", str(target))
        assert target.is_mount() and target.stat().st_dev != target.parent.stat().st_dev
        assert free(target) < VOLUME_BYTES
        (target / ".recovery-bound").touch(mode=0o600, exist_ok=False)
        yield
    finally:
        command("sudo", "umount", str(target))


def request(url, path, method="GET", body=None):
    return FIXTURE["request"](url, path, method, body)


def snapshot(url, expected="succeeded"):
    uid = request(url, "/snapshots", "POST", {})["taskUid"]
    return FIXTURE["wait_task"](url, uid, expected)


def fingerprint(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def force_full_volume(path):
    filler = path / "limit-probe"
    try:
        command("fallocate", "-l", str(free(path) + MIB), str(filler))
    except subprocess.CalledProcessError as error:
        assert "No space left on device" in error.output, error.output
    else:
        raise AssertionError(f"write beyond hard limit succeeded at {path.name}")
    finally:
        filler.unlink(missing_ok=True)


def verify_compose_policy(work, targets):
    base = work / "base.yml"
    base.write_text("services:\n  meilisearch:\n    image: " + FIXTURE["IMAGE"] + "\n"
                    "    volumes:\n      - live:/meili_data\nvolumes:\n  live: {}\n")
    overlay = Path(__file__).resolve().parents[2] / "docker-compose.meili-recovery.yml"
    args = ["docker", "compose", "--project-name", "nm-bounded-search-fixture",
            "-f", str(base), "-f", str(overlay)]
    config = dict(os.environ, NOSTRMASH_MEILI_CAPTURE_MOUNT=str(targets["scratch"]),
                  NOSTRMASH_MEILI_ARCHIVE_MOUNT=str(targets["snapshots"]))
    with subprocess.Popen(args + ["config", "--format", "json"], stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, env=config) as process:
        data, _ = process.communicate(timeout=10)
        assert process.returncode == 0, "recovery Compose overlay failed to resolve"
    service = json.loads(data)["services"]["meilisearch"]
    assert service["read_only"] and service["environment"]["TMPDIR"] == "/tmp"
    assert service["environment"]["MEILI_SNAPSHOT_DIR"] == "/recovery-snapshots"
    mounts = {mount["target"]: mount for mount in service["volumes"]}
    assert mounts["/meili_data"]["source"] == "live"
    for path, target in (("/tmp", targets["scratch"]), ("/recovery-snapshots", targets["snapshots"])):
        assert mounts[path]["source"] == str(target) and mounts[path]["bind"]["create_host_path"] is False
        marker = next(mount for mount in mounts.values() if mount["source"] == str(target / ".recovery-bound"))
        assert marker["read_only"] and marker["bind"]["create_host_path"] is False
    probe = args + ["run", "--rm", "--no-deps", "--entrypoint", "/bin/true", "meilisearch"]
    marker = targets["scratch"] / ".recovery-bound"
    try:
        subprocess.run(probe, env=config, check=True, timeout=30, capture_output=True)
        subprocess.run(args + ["create", "meilisearch"], env=config, check=True, timeout=30, capture_output=True)
        container = subprocess.check_output(args + ["ps", "--all", "-q", "meilisearch"], env=config, text=True, timeout=10).strip()
        full_id = command("docker", "inspect", "--format", "{{.Id}}", container)
        image_id = command("docker", "image", "inspect", "--format", "{{.Id}}", FIXTURE["IMAGE"])
        BOUNDARY["check_container"](full_id, image_id, targets["scratch"], targets["snapshots"])
        # Recreating with the mount folder present and its marker missing
        # must fail. A plain bind could silently write into the host root.
        marker.unlink()
        failed = subprocess.run(probe, env=config, check=False, timeout=30, capture_output=True, text=True)
        assert failed.returncode != 0 and ".recovery-bound" in failed.stderr, failed.returncode
    finally:
        marker.touch(mode=0o600, exist_ok=True)
        subprocess.run(args + ["down", "--volumes"], env=config, check=True, timeout=30, capture_output=True)


def run(work, exits):
    root = work / "fixture"
    root.mkdir()
    targets = {name: root / name for name in ("scratch", "snapshots", "restored")}
    backing = {name: work / (name + ".ext4") for name in targets}
    for name, path in targets.items():
        exits.enter_context(bounded_volume(path, backing[name]))
        limit = BOUNDARY["check_volume"](path, backing[name], VOLUME_BYTES)
        assert limit["device_bytes"] == VOLUME_BYTES and limit["charged_bytes"] >= VOLUME_BYTES
        try:
            BOUNDARY["check_volume"](path, backing[name], VOLUME_BYTES - 4096)
        except ValueError:
            pass
        else:
            raise AssertionError(f"oversized loop device accepted for {name}")
        force_full_volume(path)
    assert len({path.stat().st_dev for path in targets.values()}) == len(targets)
    verify_compose_policy(work, targets)
    docker = FIXTURE["docker"]
    containers = []

    def cleanup():
        for container in reversed(containers):
            docker("rm", "-f", container)

    exits.callback(cleanup)
    serving, url = FIXTURE["start"](root, "original", containers, read_only=True)
    FIXTURE["wait_ready"](url)
    accepted = {"id": "march", "text": "independent restoration"}
    documents = "/indexes/notes/documents"
    accepted_uid = request(url, documents + "?primaryKey=id", "POST", [accepted])["taskUid"]
    receipt = FIXTURE["wait_task"](url, accepted_uid)
    created = request(url, "/indexes", "POST", {"uid": "notes", "primaryKey": "id"})["taskUid"]
    failed_receipt = FIXTURE["wait_task"](url, created, "failed")
    snapshot(url)
    current = targets["snapshots"] / "original.snapshot"
    previous = root / "required-previous.snapshot"
    shutil.copyfile(current, previous)
    previous_digest = fingerprint(previous)
    current.unlink()

    # Confirm the restarted process keeps both bounds as part of its Docker
    # configuration. An ephemeral mount namespace alone would lose them.
    docker("restart", "-t", "5", serving)
    url = "http://" + docker("port", serving, "7700/tcp")
    FIXTURE["wait_ready"](url)
    assert request(url, documents + "/march") == accepted

    exhausted = {}
    for lane in ("scratch", "snapshots"):
        filler = targets[lane] / "unavailable-space"
        command("fallocate", "-l", str(free(targets[lane]) - 4096), str(filler))
        try:
            failed = snapshot(url, "failed")
            assert not current.exists(), f"full {lane} published an incomplete snapshot"
            assert fingerprint(previous) == previous_digest
            assert request(url, documents + "/march") == accepted
            exhausted[lane] = failed["status"]
        finally:
            filler.unlink()

    snapshot(url)
    assert current.stat().st_dev == targets["snapshots"].stat().st_dev
    assert not any(p.name.startswith(".tmp") for p in targets["scratch"].iterdir())
    digest = fingerprint(current)
    _, restored = FIXTURE["start"](root, "restored", containers, snapshot="original.snapshot", read_only=True)
    FIXTURE["wait_ready"](restored)
    assert request(restored, documents + "/march") == accepted
    assert request(restored, f"/tasks/{accepted_uid}") == receipt
    assert request(restored, f"/tasks/{created}") == failed_receipt
    assert fingerprint(current) == digest and fingerprint(previous) == previous_digest
    # ext4 on the runner and the loopback filesystem have separate flush
    # boundaries. Observe charged host extents after both have settled.
    for name, path in backing.items():
        command("sync", "-f", str(targets[name]))
        command("sync", str(path))
    volumes = {name: path.stat().st_blocks * 512 for name, path in backing.items()}
    print(json.dumps({"backing_charge_after_restore": volumes}, sort_keys=True))
    for name, path in backing.items():
        BOUNDARY["check_volume"](targets[name], path, VOLUME_BYTES)
    charge = sum(volumes.values())
    assert len(backing) * VOLUME_BYTES <= charge <= len(backing) * (VOLUME_BYTES + MIB), volumes
    print(json.dumps({"capture_scratch_refused_when_full": exhausted["scratch"],
                      "archive_refused_when_full": exhausted["snapshots"],
                      "restored_document_and_protected_receipts": True, "previous_unchanged": True,
                      "backing_files_allocated_bytes": charge,
                      "snapshot_bytes": current.stat().st_size}, sort_keys=True))


if __name__ == "__main__":
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise RuntimeError("Run only on the disposable hosted test runner")
    with tempfile.TemporaryDirectory(prefix="nm-search-bounds-") as temp, ExitStack() as stack:
        run(Path(temp), stack)
