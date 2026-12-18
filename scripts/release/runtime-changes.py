#!/usr/bin/env python3
"""Classify a proposed source change against the verified deployed commit."""

import argparse
import json
import re
import subprocess


SHA = re.compile(r"[0-9a-f]{40}")
QUERY_TEST = re.compile(r"internal/query/[^/]+_test\.go")
FORCED_REASONS = ("infrastructure", "migration", "rollback")


def runtime_paths(paths):
    """Only exempt paths verified to stay out of both serving images."""
    return [path for path in paths if not (
        path == "docs/testing.md" or QUERY_TEST.fullmatch(path)
    )]


def plan(deployed, proposed, forced_reason=None):
    if not SHA.fullmatch(deployed) or not SHA.fullmatch(proposed):
        raise ValueError("give exact deployed and proposed SHAs")
    if forced_reason is not None:
        if forced_reason not in FORCED_REASONS:
            raise ValueError("unexpected deployment reason")
        subprocess.run(["git", "cat-file", "-e", f"{proposed}^{{commit}}"], check=True)
        return {"action": "deploy", "reason": forced_reason}
    ancestry = subprocess.run(["git", "merge-base", "--is-ancestor", deployed, proposed], check=False)
    if ancestry.returncode == 1:
        return {"action": "deploy", "reason": "different_release_line"}
    ancestry.check_returncode()
    # Treat a rename as a delete plus an add. Moving a build input to an
    # ignored path still changes the runtime tree.
    changed = subprocess.check_output([
        "git", "diff", "--name-only", "--no-renames", "-z", deployed, proposed
    ])
    paths = [path.decode("utf-8", "surrogateescape") for path in changed.split(b"\0") if path]
    relevant = runtime_paths(paths)
    return {"action": "deploy" if relevant else "skip",
            "runtime_paths": relevant, "changed_paths": len(paths)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("deployed")
    parser.add_argument("proposed")
    parser.add_argument("--force", choices=FORCED_REASONS, help="record an explicit operator deployment reason")
    args = parser.parse_args()
    try:
        result = plan(args.deployed, args.proposed, args.force)
    except (ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Cannot classify release: {error}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
