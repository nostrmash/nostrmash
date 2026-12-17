#!/usr/bin/env python3
"""Inventory exact NostrMash image references without changing Docker state."""

import argparse
import collections
import json
import os
import re
import subprocess


PROGRAMME_TAG = re.compile(r"nostrmash:(?:v2|cutover|pre-cutover)-[a-z0-9][a-z0-9._-]*")
IMAGE_ID = re.compile(r"sha256:[0-9a-f]{64}")


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=30)


def docker_snapshot():
    image_ids = set(docker("image", "ls", "--all", "--quiet", "--no-trunc").splitlines())
    container_ids = set(docker("container", "ls", "--all", "--quiet", "--no-trunc").splitlines())
    return image_ids, container_ids


def inspect_all():
    image_ids, container_ids = docker_snapshot()
    if not image_ids:
        raise ValueError("Docker returned no images")
    image_format = (
        '{"id":{{json .Id}},"tags":{{json .RepoTags}},'
        '"digests":{{json .RepoDigests}},"layers":{{json .RootFS.Layers}},"size":{{json .Size}}}'
    )
    def inspect_images():
        return [json.loads(line) for line in
                docker("image", "inspect", "--format", image_format, *sorted(image_ids)).splitlines()]

    def references(images):
        return {image["id"]: (frozenset(image["tags"] or []), frozenset(image["digests"] or []))
                for image in images}

    images = inspect_images()
    containers = collections.defaultdict(list)
    if container_ids:
        for line in docker("container", "inspect", "--format", "{{.Image}} {{.Name}}",
                           *sorted(container_ids)).splitlines():
            image_id, name = line.split(maxsplit=1)
            containers[image_id].append(name.removeprefix("/"))
    if (docker_snapshot() != (image_ids, container_ids)
            or references(inspect_images()) != references(images)):
        raise ValueError("Docker references changed during inventory. Take a new snapshot.")
    return images, containers


def classify_images(images, containers, retained_ids, reviewed_tags, reviewed_digests=frozenset()):
    by_id = {image["id"]: image for image in images}
    by_tag = {tag: image["id"] for image in images for tag in image["tags"] or []}
    if missing := retained_ids - by_id.keys():
        raise ValueError("Required retained images are missing: " + ", ".join(sorted(missing)))
    if missing := reviewed_tags - by_tag.keys():
        raise ValueError("Reviewed tags are missing: " + ", ".join(sorted(missing)))
    if any(not PROGRAMME_TAG.fullmatch(tag) for tag in reviewed_tags):
        raise ValueError("Reviewed tags must identify explicit NostrMash programme images")
    present_digests = {digest for image in images for digest in image["digests"] or []}
    if missing := reviewed_digests - present_digests:
        raise ValueError("Reviewed repository digests are missing: " + ", ".join(sorted(missing)))
    if any(not digest.startswith("nostrmash@") or not IMAGE_ID.fullmatch(digest.removeprefix("nostrmash@"))
           for digest in reviewed_digests):
        raise ValueError("Reviewed repository digests must identify exact NostrMash images")

    layer_uses = collections.Counter(
        digest for image in images for digest in set(image["layers"] or [])
    )
    results = []
    for image_id, image in sorted(by_id.items()):
        tags = sorted(image["tags"] or [])
        if not (image_id in retained_ids or any(PROGRAMME_TAG.fullmatch(tag) or tag in
                {"nostrmash:coolify", "nostrmash-edge:coolify"} for tag in tags)):
            continue
        references = sorted(containers.get(image_id, []))
        digests = sorted(image["digests"] or [])
        if image_id in retained_ids:
            disposition = "retained_by_release_policy"
        elif references:
            disposition = "retained_by_container_reference"
        elif set(digests) - reviewed_digests or not tags or set(tags) - reviewed_tags:
            disposition = "retained_pending_reference_or_ownership_review"
        else:
            disposition = "eligible_for_individual_removal_review"
        results.append({
            "image_id": image_id,
            "tags": tags,
            "repository_digests": digests,
            "container_references": references,
            "logical_image_bytes": image["size"],
            "layers_shared_with_other_images": sum(layer_uses[layer] > 1 for layer in set(image["layers"] or [])),
            "layers_unique_to_this_image_snapshot": sum(layer_uses[layer] == 1 for layer in set(image["layers"] or [])),
            "disposition": disposition,
        })
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mount", required=True, help="Verified operating-capacity mount")
    parser.add_argument("--retain-image", required=True, action="append",
                        help="Exact current, rollback or staged image ID, repeatable")
    parser.add_argument("--review-tag", action="append", default=[],
                        help="Individually reviewed obsolete programme tag, repeatable")
    parser.add_argument("--review-digest", action="append", default=[],
                        help="Individually reviewed same-repository digest, repeatable")
    args = parser.parse_args()
    retained = set(args.retain_image)
    if any(not IMAGE_ID.fullmatch(image_id) for image_id in retained):
        parser.error("--retain-image requires an exact sha256 image ID")
    try:
        images, containers = inspect_all()
        records = classify_images(images, containers, retained, set(args.review_tag), set(args.review_digest))
        mount = os.statvfs(args.mount)
        docker_summary = [json.loads(line) for line in docker("system", "df", "--format", "{{json .}}").splitlines()]
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Inventory failed: {error}\n")
    print(json.dumps({
        "mount": os.path.realpath(args.mount),
        "mount_available_bytes": mount.f_bavail * mount.f_frsize,
        "docker_accounting_totals": docker_summary,
        "images": records,
    }, indent=2))


if __name__ == "__main__":
    main()
