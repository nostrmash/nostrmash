#!/usr/bin/env python3
"""Publish a SHA-pinned OpenAPI artifact and sanitized response fixtures.

Consumers can regenerate types from the published files without a sibling
checkout. This script does not change the runtime API.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
OPENAPI = ROOT / "docs" / "openapi.yaml"
FIXTURES = ROOT / "docs" / "contracts" / "fixtures"


def head_sha() -> str:
    value = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip().lower()
    if len(value) != 40 or any(ch not in "0123456789abcdef" for ch in value):
        raise SystemExit("checkout HEAD is not a 40-character lowercase hex commit")
    return value


def source_sha(explicit: str | None) -> str:
    head = head_sha()
    if explicit:
        value = explicit.strip().lower()
        if len(value) != 40 or any(ch not in "0123456789abcdef" for ch in value):
            raise SystemExit("source SHA must be a 40-character lowercase hex commit")
        if value != head:
            raise SystemExit(f"source SHA {value} does not match checkout HEAD {head}")
        return value
    return head


def digest(path: Path) -> str:
    hasher = hashlib.sha256()
    hasher.update(path.read_bytes())
    return hasher.hexdigest()


def add_deterministic(tar: tarfile.TarFile, path: Path, arcname: str) -> None:
    info = tar.gettarinfo(str(path), arcname=arcname)
    info.uid = 0
    info.gid = 0
    info.uname = ""
    info.gname = ""
    info.mtime = 0
    if info.isdir():
        tar.addfile(info)
        for child in sorted(path.iterdir(), key=lambda item: item.name):
            add_deterministic(tar, child, f"{arcname}/{child.name}")
        return
    with path.open("rb") as handle:
        tar.addfile(info, handle)


def publish(out_dir: Path, sha: str) -> Path:
    target = out_dir / sha
    if target.exists():
        shutil.rmtree(target)
    fixtures_out = target / "fixtures"
    fixtures_out.mkdir(parents=True)
    shutil.copy2(OPENAPI, target / "openapi.yaml")
    copied = []
    for fixture in sorted(FIXTURES.glob("*.json")):
        shutil.copy2(fixture, fixtures_out / fixture.name)
        copied.append(fixture.name)
    files = {
        "openapi.yaml": digest(target / "openapi.yaml"),
        **{f"fixtures/{name}": digest(fixtures_out / name) for name in copied},
    }
    archive = out_dir / f"nostrmash-openapi-{sha}.tar.gz"
    manifest = {
        "source_sha": sha,
        "openapi": "openapi.yaml",
        "one_way_policy": "OpenAPI covers contract-owned routes. Runtime may expose additional internal routes.",
        "publication": {
            "kind": "openapi-contract",
            "immutable": True,
            "archive": archive.name,
        },
        "files": files,
    }
    (target / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    if archive.exists():
        archive.unlink()
    with archive.open("wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as compressed:
            with tarfile.open(fileobj=compressed, mode="w") as tar:
                add_deterministic(tar, target, sha)
    archive_digest = digest(archive)
    publication = {
        "source_sha": sha,
        "archive": archive.name,
        "archive_sha256": archive_digest,
        "openapi_sha256": files["openapi.yaml"],
        "manifest": f"{sha}/manifest.json",
    }
    (out_dir / f"nostrmash-openapi-{sha}.publication.json").write_text(
        json.dumps(publication, indent=2, sort_keys=True) + "\n"
    )
    (out_dir / f"{archive.name}.sha256").write_text(f"{archive_digest}  {archive.name}\n")
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default=str(ROOT / "dist" / "contracts"))
    parser.add_argument("--source-sha")
    args = parser.parse_args()
    if not OPENAPI.is_file():
        raise SystemExit("docs/openapi.yaml is missing")
    if not FIXTURES.is_dir():
        raise SystemExit("docs/contracts/fixtures is missing")
    target = publish(Path(args.out), source_sha(args.source_sha))
    print(target)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.returncode)
