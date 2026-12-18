#!/usr/bin/env python3
"""Read and validate the on-disk limits of an isolated search recovery lane."""

import argparse
import json
from pathlib import Path
import re
import stat
import subprocess


def check_volume(mount: Path, backing: Path, maximum: int):
    if maximum < 4096 or mount != mount.resolve(strict=True) or backing != backing.resolve(strict=True):
        raise ValueError("use absolute canonical recovery paths and a finite positive ceiling")
    data = subprocess.check_output(
        ["findmnt", "--json", "--mountpoint", str(mount), "--output", "SOURCE,FSTYPE,OPTIONS"],
        timeout=4,
    )
    filesystems = json.loads(data)["filesystems"]
    if len(filesystems) != 1:
        raise ValueError("expected one dedicated kernel mount")
    fs = filesystems[0]
    device = fs["source"]
    if not re.fullmatch(r"/dev/loop[0-9]+", device) or fs["fstype"] != "ext4" or not {
        "rw", "nosuid", "nodev", "noexec",
    }.issubset(fs["options"].split(",")):
        raise ValueError("mount lacks the required ext4 loop-device boundary")
    block_path = Path("/sys/class/block", Path(device).name)
    if (block_path / "loop/offset").read_text().strip() != "0" or (block_path / "loop/backing_file").read_text().strip() != str(backing):
        raise ValueError("kernel loop backing identity changed")
    block_bytes = 512 * int((block_path / "size").read_text())
    info = backing.stat()
    allocated = 512 * info.st_blocks
    if not stat.S_ISREG(info.st_mode) or not 0 < block_bytes <= info.st_size <= maximum:
        raise ValueError("recovery device or logical backing exceeds its ceiling")
    if allocated < info.st_size:
        raise ValueError(f"loop backing is sparse: {allocated} physical bytes for {info.st_size} logical bytes")
    marker = (mount / ".recovery-bound").lstat()
    mounted = mount.stat()
    if not stat.S_ISREG(marker.st_mode) or marker.st_dev != mounted.st_dev or mounted.st_dev == backing.stat().st_dev:
        raise ValueError("required marker is outside the bounded filesystem")
    return {"device": device, "maximum_bytes": maximum, "device_bytes": block_bytes,
            "charged_bytes": allocated, "inode": [info.st_dev, info.st_ino]}


def check_container(container: str, image_id: str, capture: Path, archive: Path):
    if not re.fullmatch(r"[a-f0-9]{64}", container) or not re.fullmatch(r"sha256:[a-f0-9]{64}", image_id):
        raise ValueError("a full recovery container ID and an exact engine image ID are required")
    result = subprocess.check_output(["docker", "inspect", "--type", "container", container], timeout=4)
    observed, = json.loads(result)
    if observed["Id"] != container or observed["Image"] != image_id or not observed["HostConfig"]["ReadonlyRootfs"]:
        raise ValueError("serving container identity or read-only root differs")
    environment = observed["Config"]["Env"]
    for key, value in (("TMPDIR", "/tmp"), ("MEILI_SNAPSHOT_DIR", "/recovery-snapshots")):
        if [item for item in environment if item.startswith(key + "=")] != [key + "=" + value]:
            raise ValueError("serving container uses a different search recovery path")
    mounts = {mount["Destination"]: mount for mount in observed["Mounts"]}
    for destination, source, writable in (
        ("/tmp", capture, True), ("/recovery-snapshots", archive, True),
        ("/run/nostrmash-meili-capture-bound", capture / ".recovery-bound", False),
        ("/run/nostrmash-meili-archive-bound", archive / ".recovery-bound", False),
    ):
        mount = mounts.get(destination, {})
        if (mount.get("Source"), mount.get("Type"), mount.get("RW")) != (str(source), "bind", writable):
            raise ValueError("exact recovery container is missing a required bounded bind")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("capture", "archive"):
        parser.add_argument("--" + name + "-mount", type=Path, required=True)
        parser.add_argument("--" + name + "-backing", type=Path, required=True)
        parser.add_argument("--" + name + "-bytes", type=int, required=True)
    parser.add_argument("--maximum-allocated-bytes", type=int, required=True, help="combined backing and extent-metadata ceiling")
    parser.add_argument("--container", help="full container ID to additionally verify the runtime binds")
    parser.add_argument("--image-id", help="expected exact local serving engine image ID")
    args = parser.parse_args()
    try:
        if (args.container is None) != (args.image_id is None):
            raise ValueError("container and image ID must be provided together")
        capture = check_volume(args.capture_mount, args.capture_backing, args.capture_bytes)
        archive = check_volume(args.archive_mount, args.archive_backing, args.archive_bytes)
        allocated = capture["charged_bytes"] + archive["charged_bytes"]
        if capture["device"] == archive["device"] or capture["inode"] == archive["inode"]:
            raise ValueError("capture and archive must use independent backing")
        if allocated > args.maximum_allocated_bytes:
            raise ValueError("actual extent allocation exceeds the combined reservation")
        if args.container:
            check_container(args.container, args.image_id, args.capture_mount, args.archive_mount)
    except (KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        reason = str(error) if type(error) is ValueError else type(error).__name__
        parser.exit(1, f"recovery limits could not be verified ({reason})\n")
    print(json.dumps({"capture": capture, "archive": archive, "allocated_bytes": allocated, "container_verified": bool(args.container)}, sort_keys=True))


if __name__ == "__main__":
    main()
