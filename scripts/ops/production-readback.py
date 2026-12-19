#!/usr/bin/env python3
"""Report serving identities and known operational settings without exporting environment data."""

import argparse
import json
import re
import subprocess
import sys


RUNTIME_FIELDS = {
    "api": ("API_RELAY_FALLBACK_ENABLED", "API_RELAY_FALLBACK_READ_ONLY", "API_VERSIONED_AUDIENCE_ENABLED"),
    "ingestor": ("INGESTOR_BACKFILL_ENABLED", "INGESTOR_CONTINUOUS_ATTEMPTS_PER_SECOND",
                 "INGESTOR_CONTINUOUS_MAX_WRITES", "INGESTOR_DYNAMIC_RELAY_SLOTS", "INGESTOR_TRUST_GATE_MODE",
                 "RELAY_REGISTRY_ENABLED", "RELAY_REGISTRY_RECONCILE_DRAIN_TIMEOUT", "RELAY_REGISTRY_RECONCILE_POLL_INTERVAL"),
    "worker": ("WORKER_CONCURRENCY", "WORKER_AUTHOR_ANALYTICS_SWEEPER_CONCURRENCY",
               "WORKER_PROFILE_STATS_SWEEPER_CONCURRENCY", "WORKER_AUTHOR_ANALYTICS_SWEEPER_BATCH_SIZE",
               "WORKER_PROFILE_STATS_SWEEPER_BATCH_SIZE", "WORKER_MEILISEARCH_SWEEPER_CONCURRENCY",
               "WORKER_MEILISEARCH_SWEEPER_BATCH_SIZE", "WORKER_MEILISEARCH_SWEEPER_INTERVAL"),
    "trust_worker": ("TRUST_ENABLE_COMPACT_RANKING", "TRUST_ENABLE_QUALIFIED_AUDIENCE_SHADOW"),
    "edge": (),
    "meilisearch": (),
}
SHA = re.compile(r"[a-f0-9]{40}")
SETTING = re.compile(r"(?:[0-9]{1,6}(?:ms|[smh])?|true|false|trusted_only)")
HEALTH = {"healthy", "unhealthy", "starting", "none"}


def summarize(role, record):
    values = {}
    for pair in record["Config"].get("Env") or ():
        key, separator, value = pair.partition("=")
        if separator and (key == "SOURCE_COMMIT" or key in RUNTIME_FIELDS[role]):
            values[key] = value
    commit = values.pop("SOURCE_COMMIT", "")
    raw_health = record["State"].get("Health", {}).get("Status", "none")
    return {
        "role": role,
        "source": commit if SHA.fullmatch(commit) else None,
        "health": raw_health if isinstance(raw_health, str) and raw_health in HEALTH else "unknown",
        "runtime": {key: value for key, value in values.items() if SETTING.fullmatch(value)},
    }


def docker(*args):
    result = subprocess.run(["docker", *args], text=True, capture_output=True, timeout=5, check=True)
    return result.stdout


def report(project):
    if not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,62}", project):
        raise ValueError("invalid project name")
    rows = []
    for role in RUNTIME_FIELDS:
        ids = docker("ps", "-q", "--filter", f"label=com.docker.compose.project={project}",
                     "--filter", f"label=com.docker.compose.service={role}").splitlines()
        if len(ids) != 1:
            rows.append({"role": role, "container_count": len(ids)})
            continue
        if not re.fullmatch(r"[a-f0-9]{12,64}", ids[0]):
            raise ValueError("invalid container identity")
        record, = json.loads(docker("inspect", ids[0]))
        rows.append(summarize(role, record))
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(report(args.project), sort_keys=True))
    except (OSError, KeyError, TypeError, ValueError, AttributeError, subprocess.SubprocessError):
        sys.exit("Production readback failed. Inspect the selected project from a private operator terminal.")


if __name__ == "__main__":
    main()
