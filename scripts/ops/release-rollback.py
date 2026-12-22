#!/usr/bin/env python3
"""Capture and verify exact local release images and private Compose config."""

import argparse
from datetime import datetime, timezone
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
RELEASE_SET = re.compile(r"[0-9a-f]{40}(?:\.[0-9a-f]{64})?")
LEGACY_REBUILDS = ".source-rebuilds"
SHA256 = re.compile(r"[0-9a-f]{64}")
MIGRATION = re.compile(r"migrations/[0-9]{6}_[a-z0-9_]+\.sql")
APP_ROLES = ("api", "ingestor", "worker", "trust_worker", "migrate")
CONFIG_LIMIT = 2 * 1024 * 1024
# These Coolify fields are generated container identity. Preserve other
# labels because they may control routing, policy or monitoring.
RELEASE_LABELS = {"coolify.applicationId", "coolify.pullRequestId", "coolify.version", "coolify.name"}
RELEASE_ENV = {"COOLIFY_CONTAINER_NAME", "SOURCE_COMMIT", "BUILD_TIME"}
ARCHIVE_FIELDS = {"version", "source", "schema", "images", "archive_bytes", "archive_sha256", "compose_sha256"}
ARCHIVE_CAPACITY_FIELDS = {"cold_image_logical_bytes", "funded_bytes", "existing_archive_bytes", "archive_pool_limit_bytes"}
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
        ["docker", "image", "inspect", "--format", "{{.Id}} {{.Size}}", image],
        text=True, timeout=15, stderr=subprocess.DEVNULL,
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
    with subprocess.Popen(["docker", "image", "save", *images], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as saved:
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


def application_config(raw):
    compose = json.loads(raw)
    removed = False
    for service in compose["services"].values():
        environment = service.get("environment", {})
        if not isinstance(environment, dict):
            raise ValueError("expected a resolved Compose environment mapping")
        for key in tuple(environment):
            if not key.startswith("ALERTMANAGER_"):
                continue
            del environment[key]
            removed = True
    return compose, removed


def restore_config(raw, images):
    compose, _ = application_config(raw)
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
    if not ARCHIVE_FIELDS <= manifest.keys() <= ARCHIVE_FIELDS | ARCHIVE_CAPACITY_FIELDS:
        raise ValueError("invalid rollback receipt fields")
    if any(type(manifest[key]) is not int or manifest[key] < 0 for key in ARCHIVE_CAPACITY_FIELDS & manifest.keys()):
        raise ValueError("invalid rollback receipt allocation")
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


def release_set_id(source, schema, images, compose_digest):
    exact = [schema, images["app"], images["edge"], compose_digest]
    return source + "." + hashlib.sha256(json.dumps(exact, separators=(",", ":")).encode()).hexdigest()


def legacy_rebuilds(directory):
    root = directory / LEGACY_REBUILDS
    if not os.path.lexists(root):
        return []
    private_directory(root)
    folders = []
    for group in root.iterdir():
        private_directory(group)
        if not re.fullmatch(r"[0-9a-f]{12,64}", group.name):
            raise ValueError("unrecognized legacy rebuild directory")
        for archive in group.iterdir():
            if archive.name == ".capture.lock":
                info = archive.lstat()
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_size:
                    raise ValueError("unexpected legacy rebuild lock")
                continue
            if not COMMIT.fullmatch(archive.name):
                raise ValueError("unrecognized legacy rebuild archive")
            private_directory(archive)
            folders.append(archive)
            if len(folders) > 16:
                raise ValueError("legacy rebuild custody requires reconciliation")
    return folders


def import_rebuild(directory, archive):
    private_directory(directory)
    with (directory / ".capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if (directory / ".retirement.json").exists() or archive not in legacy_rebuilds(directory):
            raise ValueError("legacy import requires exact archive custody and clean retirement state")
        legacy_lock = archive.parent / ".capture.lock"
        with os.fdopen(os.open(legacy_lock, os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW, 0o600), "w") as old_lock:
            fcntl.flock(old_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            manifest, _ = verified(archive, archive.name)
            identity = release_set_id(manifest["source"], manifest["schema"], manifest["images"],
                                      manifest["compose_sha256"])
            target = directory / identity
            if os.path.lexists(target):
                raise ValueError("an archive already owns the exact release set")
            os.rename(archive, target)
            fsync_directory(archive.parent)
            fsync_directory(directory)
            return {"release_set": identity, "source": manifest["source"]}


def archive_directories(directory):
    folders = [folder for folder in directory.iterdir()
               if RELEASE_SET.fullmatch(folder.name) or folder.name.startswith((".capture-", ".stage-"))]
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
    return sum(allocated_artifacts(folder) for folder in archive_directories(directory) + legacy_rebuilds(directory))


def runtime_contract(compose):
    # The input has already had its original checksum verified. Use only a
    # separate digest for comparison. Recovery always uses the exact export.
    for name, service in compose["services"].items():
        if name in (*APP_ROLES, "edge"):
            service.pop("image", None)
            build = service.get("build")
            labels = build.get("labels") if isinstance(build, dict) else None
            if isinstance(labels, dict):
                # The exact archive still includes this value. The pinned
                # recovery definition drops the build block altogether.
                labels.pop("coolify.build-fingerprint", None)
        service.pop("container_name", None)
        for field in RELEASE_ENV:
            service.get("environment", {}).pop(field, None)
        for field in RELEASE_LABELS:
            service.get("labels", {}).pop(field, None)
    return hashlib.sha256(json.dumps(compose, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def inventory(args):
    private_directory(args.directory)
    if (args.deployed == args.previous or not MIGRATION.fullmatch(args.schema)
            or not all(RELEASE_SET.fullmatch(sha) for sha in [args.deployed, args.previous, *args.protect])
            or args.pool_limit < 1 or args.next_archive_limit < 1):
        raise ValueError("inventory requires distinct exact releases, a schema and positive limits")
    with (args.directory / ".capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        return inventory_locked(args)


def inventory_locked(args):
    entries, staging = [], [
        {"directory": str(folder.relative_to(args.directory)), "bytes": allocated_artifacts(folder),
         "disposition": "import-verified-legacy-rebuild"}
        for folder in legacy_rebuilds(args.directory)
    ]
    for folder in sorted(archive_directories(args.directory), key=lambda path: (path.stat().st_mtime_ns, path.name)):
        size = allocated_artifacts(folder)
        if not RELEASE_SET.fullmatch(folder.name):
            staging.append({"directory": folder.name, "bytes": size, "disposition": "inspect-staging"})
            continue
        source = folder.name.split(".", 1)[0]
        manifest, compose = archive_metadata(folder, source)
        if folder.name != source and folder.name != release_set_id(
            source, manifest["schema"], manifest["images"], manifest["compose_sha256"]
        ):
            raise ValueError("archive directory differs from the exact release identity")
        entries.append({"release_set": folder.name, "source": source, "schema": manifest["schema"],
                        "archive_sha256": manifest["archive_sha256"], "compose_sha256": manifest["compose_sha256"],
                        "images": manifest["images"], "bytes": size, "runtime_contract": runtime_contract(compose),
                        "keep": []})
    required = {args.deployed: "deployed", args.previous: "previous-compatible"}
    known = {entry["release_set"] for entry in entries}
    if not set(required).union(args.protect) <= known:
        raise ValueError("a required rollback archive is absent")
    for entry in entries:
        if entry["release_set"] in required:
            if entry["schema"] != args.schema:
                raise ValueError("required rollback archive needs exact schema qualification")
            entry["keep"].append(required[entry["release_set"]])
        if entry["release_set"] in args.protect:
            entry["keep"].append("explicitly-protected")
    if getattr(args, "verified_pair", False):
        # Older schema sets require explicit review before release. Ordinary
        # configuration changes are already recoverable in the retained pair.
        for entry in entries:
            if entry["schema"] != args.schema:
                entry["keep"].append("different-schema")
    else:
        for before, after in zip(entries, entries[1:]):
            if (before["schema"], before["runtime_contract"]) != (after["schema"], after["runtime_contract"]):
                for entry in (before, after):
                    if "configuration-or-schema-boundary" not in entry["keep"]:
                        entry["keep"].append("configuration-or-schema-boundary")
    stock = sum(row["bytes"] for row in entries + staging)
    candidates = [row for row in entries if not row["keep"]]
    reservation = args.next_archive_limit + METADATA_RESERVATION
    return {"archive_bytes": stock, "pool_limit": args.pool_limit, "staging": staging,
            "next_capture_reservation": reservation, "remaining_after_reservation": args.pool_limit - stock - reservation,
            "retirement_candidates": [row["release_set"] for row in candidates],
            "bytes_eligible_for_operator_review": sum(row["bytes"] for row in candidates), "archives": entries}


def require_retirement_lease(args):
    report = json.loads(read_bounded(args.lease, 16 * 1024))
    issued = datetime.fromisoformat(report["observed_at"])
    if issued.utcoffset() is None:
        raise ValueError("retirement lease lacks a time offset")
    age = (datetime.now(timezone.utc) - issued).total_seconds()
    if report.get("allow") is not True or not 0 <= age < 15 or shutil.disk_usage(args.directory).free < args.reserve:
        raise ValueError("fresh permitting lease and the physical reserve are required")
    return report["observed_at"]


def retire(args):
    private_directory(args.directory)
    approved = set(args.approved or ())
    if ((args.approved is not None and (not approved or len(approved) != len(args.approved)))
            or len(approved) > 16
            or not all(RELEASE_SET.fullmatch(sha) for sha in [*approved, args.deployed, args.previous, *args.protect])
            or args.deployed == args.previous or not MIGRATION.fullmatch(args.schema)
            or min(args.reserve, args.pool_limit, args.next_archive_limit) <= 0
            or not args.verify_live.is_absolute() or not args.verify_live.is_file()):
        raise ValueError("retirement requires explicit exact sources, current recovery identities, limits and a live verification hook")
    bootstrap = getattr(args, "bootstrap_live_source", None)
    if bootstrap and (not COMMIT.fullmatch(bootstrap) or not approved
                      or bootstrap in {args.deployed.split(".")[0], args.previous.split(".")[0]}
                      or not getattr(args, "verified_pair", False)):
        raise ValueError("unarchived live release requires an explicit retirement batch and two compatible archives")
    with (args.directory / ".capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require_retirement_lease(args)
        return retire_locked(args, approved)


def verify_retained(args, retained):
    for identity in retained:
        require_retirement_lease(args)
        verified(args.directory / identity, identity.split(".", 1)[0])


def verify_live_pair(args):
    # The operator's adapter checks runtime roles, previous compatible recovery,
    # and schema against the locked inventory before any destructive operation.
    command = [args.verify_live, args.deployed, args.previous, args.schema]
    if bootstrap := getattr(args, "bootstrap_live_source", None):
        command.append(bootstrap)
    subprocess.run(command, check=True, timeout=15, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def retire_locked(args, approved):
    root = args.directory
    journal = root / ".retirement.json"
    report = inventory_locked(args)
    live = {entry["release_set"]: entry for entry in report["archives"]}
    staging = {row["directory"] for row in report["staging"]}
    receipt = json.loads(read_bounded(journal, 16 * 1024)) if journal.exists() else None
    rolling = args.approved is None
    if rolling:
        if receipt is None:
            if staging:
                raise ValueError("rotation requires clean archive staging")
            approved = set(report["retirement_candidates"])
            if not approved:
                verify_retained(args, live)
                verify_live_pair(args)
                return {"remaining_bytes": report["archive_bytes"], "retired_bytes": 0}
        else:
            if receipt["context"].get("rolling") is not True:
                raise ValueError("interrupted retirement needs exact operator reconciliation")
            approved = set(receipt["context"]["approved"])
        if not 1 <= len(approved) <= 16 or not all(RELEASE_SET.fullmatch(sha) for sha in approved):
            raise ValueError("rotation exceeds the bounded retirement batch")
    allowed_staging = {".stage-retire-" + sha for sha in approved}
    retained = {sha: [entry["archive_sha256"], entry["compose_sha256"]]
                for sha, entry in live.items() if sha not in approved}
    context = {"version": 1, "deployed": args.deployed, "previous": args.previous, "schema": args.schema,
               "protect": sorted(args.protect), "approved": sorted(approved), "retained": retained}
    if rolling:
        context["rolling"] = True
    if getattr(args, "verified_pair", False):
        context["verified_pair"] = True
    if bootstrap := getattr(args, "bootstrap_live_source", None):
        if any(entry["source"] == bootstrap for entry in live.values()):
            raise ValueError("archive the exact live release or reconcile its existing sets first")
        context["unarchived_live_source"] = bootstrap
    if receipt is not None:
        if receipt["context"] != context or not staging <= allowed_staging:
            raise ValueError("interrupted retirement needs exact operator reconciliation")
    else:
        if staging or not approved <= live.keys():
            raise ValueError("archive set differs from approved retirement")
        receipt = {"context": context, "bytes": {sha: live[sha]["bytes"] for sha in sorted(approved)}}
    if any(live[sha]["keep"] for sha in approved.intersection(live)):
        raise ValueError("approved retirement overlaps a protected archive")
    verify_retained(args, retained)
    verify_live_pair(args)
    receipt["permitting_lease"] = require_retirement_lease(args)
    if not journal.exists():
        write_private(journal, json.dumps(receipt, sort_keys=True).encode())
        fsync_directory(root)
    for sha in sorted(approved):
        original = root / sha
        retired = root / (".stage-retire-" + sha)
        if original.exists():
            if retired.exists():
                raise ValueError("duplicate retirement stage requires reconciliation")
            os.rename(original, retired)
    fsync_directory(root)
    require_retirement_lease(args)
    for sha in sorted(approved):
        retired = root / (".stage-retire-" + sha)
        if retired.exists():
            allocated_artifacts(retired)
            for path in retired.iterdir():
                path.unlink()
            retired.rmdir()
    if {p.name for p in archive_directories(root)} != set(retained):
        raise ValueError("post-retirement inventory differs")
    receipt["remaining_bytes"] = archive_stock(root)
    receipt["retired_bytes"] = sum(receipt["bytes"].values())
    completed = root / ".retirement-complete.json"
    with os.fdopen(os.open(completed, os.O_CREAT | os.O_TRUNC | os.O_WRONLY | os.O_NOFOLLOW, 0o600), "w") as output:
        json.dump(receipt, output, sort_keys=True)
        output.flush()
        os.fsync(output.fileno())
    os.replace(completed, root / ".retirement-last.json")
    fsync_directory(root)
    journal.unlink()
    fsync_directory(root)
    return receipt


def capture_locked(args):
    if (args.directory / ".retirement.json").exists():
        raise ValueError("interrupted archive retirement needs reconciliation")
    if any(not RELEASE_SET.fullmatch(path.name) for path in archive_directories(args.directory)):
        raise ValueError("interrupted archive staging needs reconciliation")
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
    scoped_config, removed = application_config(config)
    if removed:
        # Keep the canonical Compose escaping and every application setting.
        # The alert receiver has its own recovery ownership.
        config = json.dumps(scoped_config, separators=(",", ":")).encode()
    restore_config(config, images)
    compose_digest = hashlib.sha256(config).hexdigest()
    identity = args.source
    if getattr(args, "exact_set", False):
        identity = release_set_id(args.source, args.schema, images, compose_digest)
    published = args.directory / identity
    if os.path.lexists(published):
        raise ValueError("a recovery archive already owns this release identity")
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
            "compose_sha256": compose_digest,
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
    if getattr(args, "exact_set", False):
        return {**manifest, "release_set": identity}
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    take = commands.add_parser("capture")
    check = commands.add_parser("verify")
    review = commands.add_parser("inventory")
    prune = commands.add_parser("retire")
    move = commands.add_parser("import-rebuild")
    move.add_argument("directory", type=Path)
    move.add_argument("archive", type=Path, help="exact existing legacy rebuild archive path")
    for command in (take, check):
        command.add_argument("directory", type=Path)
        command.add_argument("--source", required=True)
        command.add_argument("--schema", required=True)
    take.add_argument("--exact-set", action="store_true", help="key custody by source, schema, images and configuration")
    take.add_argument("--compose", type=Path, required=True, help="canonical JSON from docker compose config --format json")
    take.add_argument("--app", required=True)
    take.add_argument("--edge", required=True)
    for option in ("reserve", "archive-limit", "pool-limit", "funding"):
        take.add_argument("--" + option, type=int, required=True)
    check.add_argument("--restore-compose", type=Path, help="write a private, image-ID-only Compose configuration")
    for command in (review, prune):
        command.add_argument("directory", type=Path)
        command.add_argument("--deployed", required=True)
        command.add_argument("--previous", required=True)
        command.add_argument("--schema", required=True)
        command.add_argument("--protect", action="append", default=[], help="exact exceptional recovery set")
        command.add_argument("--verified-pair", action="store_true",
                             help="retain the exact compatible pair, different schemas and designated holds")
        command.add_argument("--pool-limit", type=int, required=True)
        command.add_argument("--next-archive-limit", type=int, required=True)
    retirement = prune.add_mutually_exclusive_group(required=True)
    retirement.add_argument("--approved", action="append", help="exact source approved for retirement")
    retirement.add_argument("--rotate", action="store_true", help="retire archives outside the two-release rotation and recovery holds")
    prune.add_argument("--bootstrap-live-source", help="explicitly verified running SHA without an archive")
    prune.add_argument("--lease", type=Path, required=True)
    prune.add_argument("--verify-live", type=Path, required=True)
    prune.add_argument("--reserve", type=int, required=True)
    args = parser.parse_args()
    try:
        if args.command == "capture":
            result = capture(args)
        elif args.command == "inventory":
            result = inventory(args)
        elif args.command == "retire":
            result = retire(args)
        elif args.command == "import-rebuild":
            result = import_rebuild(args.directory, args.archive)
        else:
            result, compose = verified(args.directory, args.source, args.schema)
            if args.restore_compose:
                # The canonical Compose export already encodes dollar signs
                # for replay. Only image selection changes in restore_config.
                write_private(args.restore_compose, json.dumps(compose).encode())
    except (OSError, EOFError, KeyError, TypeError, ValueError, AttributeError, tarfile.TarError, subprocess.SubprocessError):
        parser.exit(1, "Rollback archive failed. Reconcile the selected custody and funding inputs privately.\n")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
