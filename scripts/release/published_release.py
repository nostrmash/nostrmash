"""Resolve immutable NostrMash releases for the existing deployment dispatcher."""

import json
import re
import subprocess
import urllib.request


REPOSITORY = "nostrmash/nostrmash"
ORIGIN = f"https://github.com/{REPOSITORY}.git"
VERSION = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-rc\.([1-9][0-9]*))?")
SHA = re.compile(r"[0-9a-f]{40}")
ASSETS = {
    "sha256sums.txt", "sha256sums.txt.sig", "sha256sums.txt.pem",
    "nostrmash.spdx.json", "nostrmash.spdx.json.sig", "nostrmash.spdx.json.pem",
    "image-digest.txt",
}


def version(tag):
    match = VERSION.fullmatch(tag)
    if not match:
        raise ValueError("invalid production release version")
    major, minor, patch, rc = match.groups()
    return int(major), int(minor), int(patch), rc is None, int(rc or 0)


def api(path):
    request = urllib.request.Request(
        f"https://api.github.com/repos/{REPOSITORY}/{path}",
        headers={"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"},
    )
    with urllib.request.urlopen(request, timeout=15) as result:
        data = result.read(8_000_001)
    if len(data) > 8_000_000:
        raise ValueError("GitHub release response exceeds its size limit")
    return json.loads(data)


def latest_release():
    candidates = []
    for page in range(1, 21):
        releases = api(f"releases?per_page=100&page={page}")
        for release in releases:
            tag = release["tag_name"]
            if (VERSION.fullmatch(tag) and release["draft"] is False
                    and release["immutable"] is True and release["published_at"]
                    and release["prerelease"] is ("-rc." in tag)):
                candidates.append(release)
        if len(releases) < 100:
            return max(candidates, key=lambda release: version(release["tag_name"]), default=None)
    raise ValueError("GitHub release listing exceeded the configured search bound")


def qualify(release):
    """Fetch the exact tag and check the artifacts and the three trusted CI runs."""
    tag = release["tag_name"]
    version(tag)
    ref = f"refs/tags/{tag}"
    subprocess.run(
        ["git", "fetch", "--no-tags", ORIGIN, "refs/heads/main:refs/remotes/origin/main", f"{ref}:{ref}"],
        check=True, timeout=60, stdout=subprocess.DEVNULL,
    )
    source = subprocess.check_output(
        ["git", "rev-parse", "--verify", f"{ref}^{{commit}}"], text=True, timeout=10,
    ).strip()
    if not SHA.fullmatch(source):
        raise ValueError("release tag did not resolve to an exact commit")
    subprocess.run(
        ["git", "merge-base", "--is-ancestor", source, "refs/remotes/origin/main"], check=True, timeout=10,
    )
    required = ASSETS | {f"nostrmash-openapi-{source}.tar.gz"}
    assets = {
        asset["name"] for asset in release["assets"]
        if asset["state"] == "uploaded" and asset["size"] > 0
        and re.fullmatch(r"sha256:[0-9a-f]{64}", asset.get("digest") or "")
    }
    if not required <= assets:
        raise ValueError("immutable release is missing required security assets")

    for workflow, branch in (("ci.yml", "main"), ("build.yml", "main"), ("release.yml", tag)):
        runs = api(f"actions/workflows/{workflow}/runs?branch={branch}&event=push&head_sha={source}&per_page=1")
        if not any(run["head_sha"] == source and run["head_branch"] == branch
                   and run["event"] == "push" and run["conclusion"] == "success"
                   for run in runs["workflow_runs"]):
            raise ValueError(f"{workflow} has no successful exact-source run for {branch}")
    return source
