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
    if not stat.S_ISREG(info.st_mode) or not 0 < block_bytes <= info.st_size <= maximum or allocated < info.st_size:
        raise ValueError("recovery device exceeds its ceiling or its backing is sparse")
    marker = (mount / ".recovery-bound").lstat()
    mounted = mount.stat()
    if not stat.S_ISREG(marker.st_mode) or marker.st_dev != mounted.st_dev or mounted.st_dev == backing.stat().st_dev:
        raise ValueError("required marker is outside the bounded filesystem")
    return {"device": device, "maximum_bytes": maximum, "device_bytes": block_bytes,
            "charged_bytes": allocated, "inode": [info.st_dev, info.st_ino]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("capture", "archive"):
        parser.add_argument("--" + name + "-mount", type=Path, required=True)
        parser.add_argument("--" + name + "-backing", type=Path, required=True)
        parser.add_argument("--" + name + "-bytes", type=int, required=True)
    parser.add_argument("--maximum-allocated-bytes", type=int, required=True, help="combined backing and extent-metadata ceiling")
    args = parser.parse_args()
    try:
        capture = check_volume(args.capture_mount, args.capture_backing, args.capture_bytes)
        archive = check_volume(args.archive_mount, args.archive_backing, args.archive_bytes)
        allocated = capture["charged_bytes"] + archive["charged_bytes"]
        if capture["device"] == archive["device"] or capture["inode"] == archive["inode"]:
            raise ValueError("capture and archive must use independent backing")
        if allocated > args.maximum_allocated_bytes:
            raise ValueError("actual extent allocation exceeds the combined reservation")
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"recovery limits could not be verified ({type(error).__name__})\n")
    print(json.dumps({"capture": capture, "archive": archive, "allocated_bytes": allocated}, sort_keys=True))


if __name__ == "__main__":
    main()
