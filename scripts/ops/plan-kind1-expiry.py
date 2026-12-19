#!/usr/bin/env python3
"""Capture one read-only, resource-admitted production kind-1 review page."""

import argparse
import datetime
import fcntl
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tempfile


def now():
    return datetime.datetime.now(datetime.timezone.utc)


def check_resources(lease, filesystem, reserve, recovery_bytes):
    with lease.open("rb") as file:
        resource = json.loads(file.read(16_384))
    age = (now() - datetime.datetime.fromisoformat(resource["observed_at"])).total_seconds()
    free = shutil.disk_usage(filesystem).free
    if resource["allow"] is not True or not 0 <= age < 15 or free < reserve + recovery_bytes:
        raise ValueError("a fresh admission lease and funded recovery headroom are required")
    return free


def plan(args):
    directory = args.output.parent
    metadata = directory.lstat()
    if not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid != os.getuid() or metadata.st_mode & 0o077:
        raise ValueError("the review path requires a private operator-owned directory")
    os.umask(0o077)
    with (directory / ".expiry-planner.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        free = check_resources(args.lease, args.filesystem, args.reserve, args.recovery_bytes)
        cutoff = now().isoformat()
        command = [str(args.audit), "-active-custody", "-exact-kind1-candidates", "-at", cutoff, "-size", "128"]
        if args.after_first_seen:
            command.extend(["-after-first-seen", args.after_first_seen, "-after-id", args.after_id])
        result = subprocess.run(command, capture_output=True, check=True, timeout=12)
        page = json.loads(result.stdout)
        if page["generation"] != args.generation or page["digest"] != args.digest:
            raise ValueError("the candidate page changed the approved serving authority")
        candidates = len(page["payload_sha256_by_id"])
        if candidates > 32 or page["payload_bytes"] > args.max_payload_bytes:
            raise ValueError("the candidate page exceeded the reviewed payload cap")
        final_free = check_resources(args.lease, args.filesystem, args.reserve, args.recovery_bytes)
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=directory, delete=False) as file:
            staged = Path(file.name)
            try:
                json.dump(page, file, sort_keys=True)
                file.write("\n")
                file.flush()
                os.fsync(file.fileno())
                # Each name denotes one reviewed page. Never overwrite an
                # earlier page or advance an outstanding cursor automatically.
                os.link(staged, args.output, follow_symlinks=False)
            finally:
                staged.unlink(missing_ok=True)
        print(json.dumps({"generation": page["generation"], "cutoff": page["cutoff"], "scanned": page["scanned"],
                          "candidates": candidates, "payload_bytes": page["payload_bytes"],
                          "physical_free_bytes": min(free, final_free), "page_full": page["page_full"]}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("audit", type=Path, help="exact qualified lifecycle-audit executable")
    parser.add_argument("output", type=Path, help="new private review receipt path")
    parser.add_argument("--lease", type=Path, required=True)
    parser.add_argument("--filesystem", type=Path, required=True)
    parser.add_argument("--reserve", type=int, default=100_000_000_000)
    parser.add_argument("--recovery-bytes", type=int, required=True)
    parser.add_argument("--max-payload-bytes", type=int, required=True)
    parser.add_argument("--generation", type=int, required=True)
    parser.add_argument("--digest", required=True)
    parser.add_argument("--after-first-seen")
    parser.add_argument("--after-id")
    args = parser.parse_args()
    if (not args.audit.is_absolute() or args.reserve < 100_000_000_000
            or min(args.recovery_bytes, args.max_payload_bytes, args.generation) <= 0
            or bool(args.after_first_seen) != bool(args.after_id)):
        parser.error("require the exact audit path, a funded recovery and either both cursor fields or neither")
    try:
        plan(args)
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as err:
        # Audit errors and paths may include private database connection details.
        parser.exit(1, f"Kind-1 review was not staged ({type(err).__name__}).\n")


if __name__ == "__main__":
    main()
