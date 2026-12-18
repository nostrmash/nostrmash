#!/usr/bin/env python3
"""Capture and verify exact local release images and private Compose config."""

import argparse
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tarfile
import tempfile


IMAGE_ID = re.compile(r"sha256:[0-9a-f]{64}")
COMMIT = re.compile(r"[0-9a-f]{40}")
SHA256 = re.compile(r"[0-9a-f]{64}")
MIGRATION = re.compile(r"migrations/[0-9]{6}_[a-z0-9_]+\.sql")
APP_ROLES = ("api", "ingestor", "worker", "trust_worker", "migrate")
CONFIG_LIMIT = 2 * 1024 * 1024
# These Coolify fields are generated container identity. Preserve other
# labels because they may control routing, policy or monitoring.
RELEASE_LABELS = {"coolify.applicationId", "coolify.pullRequestId", "coolify.version", "coolify.name"}
RELEASE_ENV = {"COOLIFY_CONTAINER_NAME", "SOURCE_COMMIT", "BUILD_TIME"}
ARTIFACTS = ("images.tar.gz", "compose.json", "release.json")
METADATA_RESERVATION = CONFIG_LIMIT + 32 * 1024
BLOCK = 1024 * 1024


def private_directory(directory):
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise ValueError("the archive directory must be privately owned by the operator")


def read_bounded(filename, limit=CONFIG_LIMIT):
    if not stat.S_ISREG(filename.lstat().st_mode):
        raise ValueError("expected an ordinary file")
    with filename.open("rb") as source:
        value = source.read(limit + 1)
    if len(value) > limit:
        raise ValueError("file exceeds its review limit")
    return value


def file_hash(filename):
    if not stat.S_ISREG(filename.lstat().st_mode):
        raise ValueError("expected a regular archive file")
    digest = hashlib.sha256()
    with filename.open("rb") as source:
        for chunk in iter(lambda: source.read(BLOCK), b""):
            digest.update(chunk)
    return digest.hexdigest()


def inspect_image(image):
    if not IMAGE_ID.fullmatch(image):
        raise ValueError("capture requires full immutable image IDs")
    output = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}} {{.Size}}", image], text=True, timeout=15
    )
    identity, size = output.strip().split()
    if identity != image or int(size) <= 0:
        raise ValueError("Docker returned unexpected image identity or size")
    return int(size)


class CappedOutput:
    def __init__(self, sink, limit, reserve):
        self.sink = sink
        self.limit = limit
        self.reserve = reserve
        self.amount = 0

    def write(self, data):
        self.amount += len(data)
        if self.amount > self.limit:
            raise ValueError("compressed archive exceeds its funded limit")
        status = os.fstatvfs(self.sink.fileno())
        if status.f_bavail * status.f_frsize - len(data) < self.reserve:
            raise ValueError("capture would spend the physical reserve")
        return self.sink.write(data)


def save_images(destination, images, limit, reserve):
    with subprocess.Popen(["docker", "image", "save", *images], stdout=subprocess.PIPE) as saved:
        try:
            flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY
            with os.fdopen(os.open(destination, flags, 0o600), "wb") as target:
                bounded = CappedOutput(target, limit, reserve)
                with gzip.GzipFile(filename="", mode="wb", fileobj=bounded, compresslevel=1, mtime=0) as zipped:
                    shutil.copyfileobj(saved.stdout, zipped, BLOCK)
                if saved.wait(timeout=15) != 0:
                    raise ValueError("Docker did not finish saving the image pair")
                target.flush()
                os.fsync(target.fileno())
        finally:
            if saved.poll() is None:
                saved.kill()


def restore_config(raw, images):
    compose = json.loads(raw)
    services = compose["services"]
    for role, image in [(role, images["app"]) for role in APP_ROLES] + [("edge", images["edge"])]:
        service = services[role]
        service.pop("build", None)
        service["image"] = image
        service["pull_policy"] = "never"
    return compose


def oci_configurations(digest, descriptors, members, depth=0):
    if depth > 3 or digest not in descriptors:
        raise ValueError("archive is missing an OCI index descriptor")
    descriptor = descriptors[digest]
    if "manifests" in descriptor:
        children = descriptor["manifests"]
        if not isinstance(children, list) or not 1 <= len(children) <= 32:
            raise ValueError("archive contains an invalid OCI image index")
        configs = set()
        for child in children:
            configs.update(oci_configurations(child["digest"], descriptors, members, depth + 1))
        return configs
    configuration = descriptor["config"]["digest"]
    blobs = [configuration, *(layer["digest"] for layer in descriptor.get("layers", []))]
    if any(not IMAGE_ID.fullmatch(blob) or "blobs/sha256/" + blob[7:] not in members for blob in blobs):
        raise ValueError("archive is missing an OCI image blob")
    return {configuration}


def archive_images(filename, expected):
    members = set()
    config_ids = {}
    manifest = None
    descriptors = {}
    with tarfile.open(filename, mode="r|gz") as archive:
        for member in archive:
            if member.isdir():
                continue
            if not member.isfile() or member.name in members:
                raise ValueError("unexpected archive member")
            members.add(member.name)
            if len(members) > 4096:
                raise ValueError("archive contains too many image objects")
            if member.name == "manifest.json":
                if member.size > CONFIG_LIMIT:
                    raise ValueError("archive manifest exceeds its limit")
                manifest = json.load(archive.extractfile(member))
            elif member.size <= CONFIG_LIMIT and re.fullmatch(r"(blobs/sha256/)?[0-9a-f]{64}(\.json)?", member.name):
                raw = archive.extractfile(member).read()
                digest = "sha256:" + hashlib.sha256(raw).hexdigest()
                config_ids[member.name] = digest
                if member.name.startswith("blobs/sha256/") and digest[7:] == member.name.rsplit("/", 1)[-1]:
                    try:
                        descriptor = json.loads(raw)
                    except (UnicodeError, ValueError):
                        continue
                    if isinstance(descriptor, dict):
                        config_ref = descriptor.get("config")
                        if "manifests" in descriptor or (isinstance(config_ref, dict) and "digest" in config_ref):
                            descriptors[digest] = descriptor
    if not isinstance(manifest, list) or not manifest:
        raise ValueError("missing Docker archive manifest")
    oci_roots = {digest: oci_configurations(digest, descriptors, members)
                 for digest in expected & descriptors.keys()}
    found = set()
    for entry in manifest:
        if entry.get("RepoTags"):
            raise ValueError("archive would replace a mutable local image tag")
        if not entry.get("Layers") or not set(entry["Layers"]).issubset(members):
            raise ValueError("archive is missing image layers")
        if entry["Config"] not in config_ids:
            raise ValueError("archive is missing image configuration")
        configuration = config_ids[entry["Config"]]
        # A legacy image ID identifies its config. Docker's containerd store
        # can expose a content-addressed OCI manifest or a full image index.
        aliases = {configuration} | {digest for digest, configs in oci_roots.items() if configuration in configs}
        matches = aliases & expected
        if len(matches) != 1:
            raise ValueError("archive image has an unexpected or ambiguous identity")
        found.update(matches)
    if found != expected or len(manifest) != len(expected):
        raise ValueError("archive does not contain exactly the expected image pair")


def write_private(filename, value):
    with os.fdopen(os.open(filename, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as target:
        target.write(value)
        target.flush()
        os.fsync(target.fileno())


def archive_metadata(directory, expected_source=None, expected_schema=None):
    private_directory(directory)
    manifest = json.loads(read_bounded(directory / "release.json"))
    if (manifest["version"] != 1 or not COMMIT.fullmatch(manifest["source"])
            or not MIGRATION.fullmatch(manifest["schema"])):
        raise ValueError("invalid archive identity")
    if (expected_source and manifest["source"] != expected_source
            or expected_schema and manifest["schema"] != expected_schema):
        raise ValueError("archive source or exact migration head differs from the requested recovery point")
    if set(manifest["images"]) != {"app", "edge"} or any(
        not IMAGE_ID.fullmatch(image) for image in manifest["images"].values()
    ):
        raise ValueError("invalid archive image identity")
    archive = directory / "images.tar.gz"
    archive_info = archive.lstat()
    if (not stat.S_ISREG(archive_info.st_mode) or archive_info.st_size != manifest["archive_bytes"]
            or not SHA256.fullmatch(manifest["archive_sha256"])):
        raise ValueError("archive length or checksum metadata differs")
    config = read_bounded(directory / "compose.json")
    if hashlib.sha256(config).hexdigest() != manifest["compose_sha256"]:
        raise ValueError("configuration checksum differs")
    return manifest, restore_config(config, manifest["images"])


def verified(directory, expected_source=None, expected_schema=None):
    manifest, config = archive_metadata(directory, expected_source, expected_schema)
    archive = directory / ARTIFACTS[0]
    if file_hash(archive) != manifest["archive_sha256"]:
        raise ValueError("archive checksum differs")
    archive_images(archive, set(manifest["images"].values()))
    return manifest, config


def capture(args):
    private_directory(args.directory)
    with (args.directory / ".capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return capture_locked(args)


def fsync_directory(directory):
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def archive_directories(directory):
    folders = [folder for folder in directory.iterdir()
               if COMMIT.fullmatch(folder.name) or folder.name.startswith((".capture-", ".stage-"))]
    if len(folders) > 32:
        raise ValueError("archive custody requires reconciliation")
    for folder in folders:
        private_directory(folder)
    return folders


def allocated_artifacts(folder):
    total = 0
    for path in folder.iterdir():
        if path.name not in (*ARTIFACTS, "compose.err", "rollback.py"):
            raise ValueError("unclassified file in the rollback pool")
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("unexpected rollback artifact type")
        total += max(info.st_size, info.st_blocks * 512)
    return total


def archive_stock(directory):
    return sum(allocated_artifacts(folder) for folder in archive_directories(directory))


def runtime_contract(compose):
    # The input has already had its original checksum verified. Use only a
    # separate digest for comparison. Recovery always uses the exact export.
    for name, service in compose["services"].items():
        if name in (*APP_ROLES, "edge"):
            service.pop("image", None)
        service.pop("container_name", None)
        for field in RELEASE_ENV:
            service.get("environment", {}).pop(field, None)
        for field in RELEASE_LABELS:
            service.get("labels", {}).pop(field, None)
    return hashlib.sha256(json.dumps(compose, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def inventory(args):
    private_directory(args.directory)
    if (args.deployed == args.previous or not MIGRATION.fullmatch(args.schema)
            or not all(COMMIT.fullmatch(sha) for sha in [args.deployed, args.previous, *args.protect])
            or args.pool_limit < 1 or args.next_archive_limit < 1):
        raise ValueError("inventory requires distinct exact releases, a schema and positive limits")
    with (args.directory / ".capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        entries, staging = [], []
        for folder in sorted(archive_directories(args.directory), key=lambda path: (path.stat().st_mtime_ns, path.name)):
            size = allocated_artifacts(folder)
            if not COMMIT.fullmatch(folder.name):
                staging.append({"directory": folder.name, "bytes": size, "disposition": "inspect-staging"})
                continue
            manifest, compose = archive_metadata(folder, folder.name)
            entries.append({"source": folder.name, "schema": manifest["schema"],
                            "archive_sha256": manifest["archive_sha256"], "compose_sha256": manifest["compose_sha256"],
                            "images": manifest["images"], "bytes": size, "runtime_contract": runtime_contract(compose),
                            "keep": []})
        required = {args.deployed: "deployed", args.previous: "previous-compatible"}
        known = {entry["source"] for entry in entries}
        if not set(required).union(args.protect) <= known:
            raise ValueError("a required rollback archive is absent")
        for entry in entries:
            if entry["source"] in required:
                if entry["schema"] != args.schema:
                    raise ValueError("required rollback archive needs exact schema qualification")
                entry["keep"].append(required[entry["source"]])
            if entry["source"] in args.protect:
                entry["keep"].append("explicitly-protected")
        for before, after in zip(entries, entries[1:]):
            if (before["schema"], before["runtime_contract"]) != (after["schema"], after["runtime_contract"]):
                for entry in (before, after):
                    if "configuration-or-schema-boundary" not in entry["keep"]:
                        entry["keep"].append("configuration-or-schema-boundary")
        stock = sum(row["bytes"] for row in entries + staging)
        review = sum(row["bytes"] for row in entries if not row["keep"])
        reservation = args.next_archive_limit + METADATA_RESERVATION
        return {"archive_bytes": stock, "pool_limit": args.pool_limit, "staging": staging,
                "next_capture_reservation": reservation, "remaining_after_reservation": args.pool_limit - stock - reservation,
                "bytes_eligible_for_operator_review": review, "archives": entries}


def capture_locked(args):
    if not COMMIT.fullmatch(args.source) or not MIGRATION.fullmatch(args.schema):
        raise ValueError("expected exact source SHA and migration audit ID")
    images = {"app": args.app, "edge": args.edge}
    if len(set(images.values())) != 2:
        raise ValueError("app and edge must be different image IDs")
    logical = sum(inspect_image(image) for image in images.values())
    if args.archive_limit < 1 or args.reserve < 1 or args.funding < logical + args.archive_limit:
        raise ValueError("fund the compressed archive and a separate cold image-store copy")
    if shutil.disk_usage(args.directory).free < args.reserve + args.funding:
        raise ValueError("available space does not cover the reserve and funded recovery")
    config = read_bounded(args.compose)
    restore_config(config, images)
    published = args.directory / args.source
    if published.exists():
        raise ValueError("a recovery archive already owns this source commit")
    # Existing verified archives and interrupted captures both occupy space.
    # A full pool stops capture and leaves custody decisions to the operator.
    existing = archive_stock(args.directory)
    if existing + args.archive_limit + METADATA_RESERVATION > args.pool_limit:
        raise ValueError("verified rollback pool lacks room for this archive")
    with tempfile.TemporaryDirectory(prefix=".capture-", dir=args.directory) as stage:
        staging = Path(stage)
        archive = staging / "images.tar.gz"
        save_images(archive, list(images.values()), args.archive_limit, args.reserve)
        write_private(staging / "compose.json", config)
        manifest = {
            "version": 1, "source": args.source, "schema": args.schema, "images": images,
            "archive_bytes": archive.stat().st_size, "archive_sha256": file_hash(archive),
            "compose_sha256": hashlib.sha256(config).hexdigest(),
            "cold_image_logical_bytes": logical, "funded_bytes": args.funding,
            "existing_archive_bytes": existing, "archive_pool_limit_bytes": args.pool_limit,
        }
        write_private(staging / "release.json", json.dumps(manifest, sort_keys=True).encode())
        verified(staging, args.source, args.schema)
        if archive_stock(args.directory) > args.pool_limit:
            raise ValueError("verified archive exceeds the physical pool limit")
        # Publish only a completed archive while holding the root lock.
        fsync_directory(staging)
        os.rename(staging, published)
        fsync_directory(args.directory)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    take = commands.add_parser("capture")
    check = commands.add_parser("verify")
    review = commands.add_parser("inventory")
    for command in (take, check):
        command.add_argument("directory", type=Path)
        command.add_argument("--source", required=True)
        command.add_argument("--schema", required=True)
    take.add_argument("--compose", type=Path, required=True, help="canonical JSON from docker compose config --format json")
    take.add_argument("--app", required=True)
    take.add_argument("--edge", required=True)
    for option in ("reserve", "archive-limit", "pool-limit", "funding"):
        take.add_argument("--" + option, type=int, required=True)
    check.add_argument("--restore-compose", type=Path, help="write a private, image-ID-only Compose configuration")
    review.add_argument("directory", type=Path)
    review.add_argument("--deployed", required=True)
    review.add_argument("--previous", required=True)
    review.add_argument("--schema", required=True)
    review.add_argument("--protect", action="append", default=[])
    review.add_argument("--pool-limit", type=int, required=True)
    review.add_argument("--next-archive-limit", type=int, required=True)
    args = parser.parse_args()
    try:
        if args.command == "capture":
            result = capture(args)
        elif args.command == "inventory":
            result = inventory(args)
        else:
            result, compose = verified(args.directory, args.source, args.schema)
            if args.restore_compose:
                # The canonical Compose export already encodes dollar signs
                # for replay. Only image selection changes in restore_config.
                write_private(args.restore_compose, json.dumps(compose).encode())
    except (OSError, EOFError, KeyError, TypeError, ValueError, tarfile.TarError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Rollback archive failed: {error}\n")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
