#!/usr/bin/env python3
"""Classify a proposed source change against the verified deployed commit."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import tempfile
import re
import subprocess
import time

import published_release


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


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def record_dispatch(marker, receipt):
    with tempfile.NamedTemporaryFile(mode="w", dir=marker.parent, prefix=".dispatch-", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(receipt, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(temporary, marker)
            sync_directory(marker.parent)
        finally:
            temporary.unlink(missing_ok=True)


def dispatch(directory, project, proposed, forced_reason, prepare_hook, deploy_hook, finalize_hook=None,
             *, publication=False):
    """Hold release ownership through healthy exact-source confirmation."""
    if (directory.is_symlink() or not directory.is_dir()
            or directory.stat().st_mode & 0o077 or directory.stat().st_uid != os.geteuid()):
        raise ValueError("a private release state directory is required")
    if not publication and (not proposed or not SHA.fullmatch(proposed)):
        raise ValueError("give the exact proposed SHA")
    hooks = (prepare_hook, deploy_hook) if finalize_hook is None else (prepare_hook, deploy_hook, finalize_hook)
    if not all(hook.is_absolute() and hook.is_file() for hook in hooks):
        raise ValueError("operator release hooks must be absolute files")
    marker = directory / "in-flight.json"
    with (directory / ".deployment.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if not publication:
                raise
            # The publisher can briefly own this lock during its readback.
            # Retry acquisition once, before reading any state or running hooks.
            time.sleep(3)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        release_state = directory / "published-release.json"
        ticket = None
        if publication:
            release = published_release.latest_release()
            if release is None:
                return {"action": "no_eligible_release"}
            tag = release["tag_name"]
            previous = json.loads(release_state.read_text()) if release_state.exists() else None
            if previous and published_release.version(tag) < published_release.version(previous["tag"]):
                return {"action": "stale_release", "tag": tag}
            if previous and tag == previous["tag"]:
                if release["id"] != previous["id"]:
                    raise ValueError("published release identity changed")
                if previous["handled"]:
                    return {"action": "already_handled", "tag": tag, "source": previous["source"]}
            proposed = published_release.qualify(release)
            if previous and tag == previous["tag"] and proposed != previous["source"]:
                raise ValueError("published source identity changed")
            ticket = {"id": release["id"], "tag": tag, "source": proposed, "handled": False}
        deployed = deployed_source(project)
        if marker.exists():
            if marker.stat().st_size > 1024:
                raise ValueError("dispatch receipt requires operator reconciliation")
            prior = json.loads(marker.read_text())
            ordinary = {"project", "from", "to"}
            finalizing = ordinary | {"finalize", "deploy_verified"}
            if (not isinstance(prior, dict) or set(prior) not in (ordinary, finalizing)
                    or not SHA.fullmatch(str(prior["from"])) or prior["project"] != project or prior["to"] != deployed):
                raise ValueError("deployment result is unresolved; reconcile Coolify before retrying")
            if prior["from"] == prior["to"]:
                raise ValueError("same-source deployment needs configuration or migration evidence before retrying")
            if "finalize" in prior:
                reason = prior["finalize"]
                if finalize_hook is None or reason not in (*FORCED_REASONS, "runtime"):
                    raise ValueError("the deployment receipt requires its recovery finalizer")
                if prior["deploy_verified"] is not True:
                    raise ValueError("deployment success is unresolved; verify the deployment result before archive finalization")
                subprocess.run([finalize_hook, prior["from"], deployed, reason], check=True, timeout=600)
                if deployed_source(project) != deployed:
                    raise ValueError("deployed source changed during release finalization")
            marker.unlink()
            sync_directory(directory)
            if proposed == deployed:
                return confirm_release(release_state, ticket, {"action": "confirmed_after_restart", "deployed": deployed})
        decision = plan(deployed, proposed, forced_reason)
        if ticket is not None and decision["action"] == "skip" and deployed != proposed:
            # A published release serves its exact source, including test-only diffs.
            decision["action"] = "deploy"
        if decision["action"] == "skip":
            return confirm_release(release_state, ticket, {**decision, "deployed": deployed})
        if decision.get("reason") == "different_release_line":
            raise ValueError("deployment lineage diverged; use an explicit recovery override")
        if ticket is not None:
            record_dispatch(release_state, ticket)
        reason = decision.get("reason", "runtime")
        subprocess.run([prepare_hook, deployed, proposed, reason], check=True, timeout=600)
        if deployed_source(project) != deployed:
            raise ValueError("deployed source changed after release preparation")
        receipt = {"project": project, "from": deployed, "to": proposed}
        if finalize_hook is not None:
            receipt["finalize"] = reason
            receipt["deploy_verified"] = False
        record_dispatch(marker, receipt)
        subprocess.run([deploy_hook, deployed, proposed, reason], check=True, timeout=1200)
        if deployed_source(project) != proposed:
            raise ValueError("healthy application roles have yet to confirm the proposed source")
        if finalize_hook is not None:
            receipt["deploy_verified"] = True
            record_dispatch(marker, receipt)
            subprocess.run([finalize_hook, deployed, proposed, reason], check=True, timeout=600)
            if deployed_source(project) != proposed:
                raise ValueError("deployed source changed during release finalization")
        marker.unlink()
        sync_directory(directory)
        return confirm_release(release_state, ticket, {**decision, "deployed": proposed})


def confirm_release(path, ticket, result):
    if ticket is not None:
        record_dispatch(path, {**ticket, "handled": True})
        result.update(release_id=ticket["id"], tag=ticket["tag"])
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sources", nargs="*", metavar="SHA",
                        help="proposed SHA, or deployed SHA followed by proposed SHA without --compose-project")
    parser.add_argument("--published", action="store_true", help="deploy the newest qualified immutable GitHub release")
    parser.add_argument("--compose-project", help="verify the deployed source directly from the running Compose project")
    parser.add_argument("--force", choices=FORCED_REASONS, help="record an explicit operator deployment reason")
    parser.add_argument("--dispatch-state", type=Path, help="private release-lock and in-flight receipt directory")
    parser.add_argument("--prepare-hook", type=Path, help="operator hook that verifies funding and exact rollback custody")
    parser.add_argument("--deploy-hook", type=Path, help="operator hook that deploys the exact source and waits for completion")
    parser.add_argument("--finalize-hook", type=Path, help="verify candidate custody and rotate after successful deployment")
    parser.add_argument("--alert-hook", type=Path, help="operator hook that delivers a bounded dispatch failure receipt")
    args = parser.parse_args()
    if not args.published and len(args.sources) != (1 if args.compose_project else 2):
        parser.error("give the proposed SHA and either a deployed SHA or --compose-project")
    proposed = args.sources[-1] if args.sources else None
    hooks = (args.dispatch_state, args.prepare_hook, args.deploy_hook, args.alert_hook)
    if any(hooks) and (not all(hooks) or args.compose_project is None):
        parser.error("dispatch needs state, prepare, deploy and alert options and --compose-project")
    if args.finalize_hook is not None and args.dispatch_state is None:
        parser.error("release finalization requires the serialized dispatcher")
    if args.published:
        if args.sources or args.force or not all(hooks) or args.finalize_hook is None:
            parser.error("published releases require all dispatcher hooks and cannot take a revision or a force override")
    if args.alert_hook is not None and (not args.alert_hook.is_absolute() or not args.alert_hook.is_file()):
        parser.error("the alert hook must be an absolute operator-owned file")
    try:
        if args.dispatch_state is not None:
            result = dispatch(args.dispatch_state, args.compose_project, proposed, args.force,
                              args.prepare_hook, args.deploy_hook, args.finalize_hook, publication=args.published)
            print(json.dumps(result, sort_keys=True))
            return
        deployed = args.sources[0] if args.compose_project is None else deployed_source(args.compose_project)
        result = plan(deployed, proposed, args.force)
        if args.compose_project is not None:
            result["deployed"] = deployed
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as error:
        if args.alert_hook is not None:
            try:
                subprocess.run([args.alert_hook, args.compose_project, proposed or "published-release", type(error).__name__],
                               check=True, timeout=15)
            except (OSError, subprocess.SubprocessError):
                parser.exit(1, f"Release dispatch failed and the alert did not confirm delivery ({type(error).__name__})\n")
        parser.exit(1, f"Cannot classify release: {error}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
