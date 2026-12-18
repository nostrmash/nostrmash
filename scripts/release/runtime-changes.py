#!/usr/bin/env python3
"""Classify a proposed source change against the verified deployed commit."""

import argparse
import json
import re
import subprocess


SHA = re.compile(r"[0-9a-f]{40}")
QUERY_TEST = re.compile(r"internal/query/[^/]+_test\.go")
FORCED_REASONS = ("infrastructure", "migration", "rollback")
PROJECT = re.compile(r"[a-z0-9][a-z0-9_-]*")
CONTAINER = re.compile(r"[0-9a-f]{64}")
ROLE_PORTS = {"api": 8080, "ingestor": 9090, "worker": 9090, "trust_worker": 9090}
BUILD_COMMIT = re.compile(r'(?<=\bcommit=")[0-9a-f]{40}(?=")')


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


def docker_output(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=5).strip()


def running_containers(project):
    containers = {}
    for role in (*ROLE_PORTS, "edge"):
        container = docker_output(
            "ps", "--no-trunc", "--filter", f"label=com.docker.compose.project={project}",
            "--filter", f"label=com.docker.compose.service={role}", "--format", "{{.ID}}",
        )
        if not CONTAINER.fullmatch(container):
            raise ValueError(f"expected one running {role} container in {project}")
        containers[role] = container
    return containers


def deployed_source(project):
    if not PROJECT.fullmatch(project):
        raise ValueError("invalid Compose project name")
    containers = running_containers(project)
    commits = set()
    for role, container in containers.items():
        if docker_output("inspect", "--format", "{{.State.Health.Status}}", container) != "healthy":
            raise ValueError(f"running {role} container is unhealthy")
        if role in ROLE_PORTS:
            script = 'busybox wget -T 3 -qO- "$1" | busybox grep -F "nostrmash_build_info{"'
            metric = docker_output("exec", container, "sh", "-c", script, "runtime-changes",
                                   f"http://127.0.0.1:{ROLE_PORTS[role]}/metrics")
            observed = BUILD_COMMIT.findall(metric)
            if len(observed) != 1:
                raise ValueError(f"running {role} did not report one exact source commit")
            commits.update(observed)
    if len(commits) != 1 or running_containers(project) != containers:
        raise ValueError("serving roles disagree or changed during preflight")
    return commits.pop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("deployed", nargs="?", help="previously verified deployed source commit")
    parser.add_argument("proposed")
    parser.add_argument("--compose-project", help="verify the deployed source directly from the running Compose project")
    parser.add_argument("--force", choices=FORCED_REASONS, help="record an explicit operator deployment reason")
    args = parser.parse_args()
    if (args.deployed is None) == (args.compose_project is None):
        parser.error("provide a deployed commit or --compose-project")
    try:
        deployed = args.deployed if args.compose_project is None else deployed_source(args.compose_project)
        result = plan(deployed, args.proposed, args.force)
        if args.compose_project is not None:
            result["deployed"] = deployed
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Cannot classify release: {error}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
