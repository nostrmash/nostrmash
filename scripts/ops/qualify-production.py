#!/usr/bin/env python3
"""Judge captured production evidence without changing deployment state.

`--fixture DIR` reads sanitized files. Live collection is a separate read-only
helper so this tool cannot become a second release controller or Coolify trigger.

Prints two results:
  correctness: pass|fail
  operational: ok|warning

Incomplete, stale, malformed or ambiguous evidence is never treated as healthy.
Operational warnings do not rewrite a correctness pass into a deploy failure.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path


REQUIRED_ROLES = ("api", "ingestor", "worker", "edge")
OPTIONAL_ROLES = ("trust_worker", "meilisearch")
KNOWN_ROLES = REQUIRED_ROLES + OPTIONAL_ROLES
SHA_LEN = 40
CORRECTNESS_FRESHNESS = timedelta(minutes=15)
OPERATIONAL_FRESHNESS = timedelta(minutes=60)
FUTURE_SKEW = timedelta(seconds=60)
STORAGE_LEVELS = {
    "normal",
    "warn",
    "aggressive",
    "disable_hydration",
    "pause_candidate",
    "watch",
    "hold",
    "protect",
    "emergency",
}
ROLE_HEALTH = {"healthy", "unhealthy", "starting", "none", "unknown"}
MONITOR_STATUSES = {"healthy", "unhealthy", "down", "degraded", "unavailable", "unknown"}


class Unavailable(Exception):
    pass


def read_text(root: Path, name: str) -> str:
    path = root / name
    if not path.exists():
        raise Unavailable(name)
    return path.read_text().strip()


def read_json(root: Path, name: str):
    raw = read_text(root, name)
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise Unavailable(f"{name} is not JSON") from exc


def valid_sha(value: object) -> bool:
    return isinstance(value, str) and len(value) == SHA_LEN and all(ch in "0123456789abcdef" for ch in value)


def parse_time(value: object) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
        return parsed.astimezone(timezone.utc) if parsed.tzinfo is not None else None
    except (ValueError, OverflowError):
        return None


def observation_now(root: Path, live: bool) -> datetime:
    path = root / "now"
    if live:
        if path.exists():
            raise Unavailable("historical fixture clock cannot be used for live qualification")
        return datetime.now(timezone.utc)
    if path.exists():
        parsed = parse_time(path.read_text().strip())
        if parsed is None:
            raise Unavailable("now is not a timestamp")
        return parsed
    return datetime.now(timezone.utc)


def freshness_state(document: dict, now: datetime, window: timedelta) -> str:
    observed = parse_time(document.get("observed_at"))
    if observed is None:
        return "malformed"
    if observed - now > FUTURE_SKEW:
        return "future"
    if now - observed > window:
        return "stale"
    return "current"


def collection_object(pairs: list[tuple]) -> dict:
    document = dict(pairs)
    if len(document) != len(pairs):
        raise ValueError("duplicate collection keys")
    return document


def invalid_json_constant(token: str) -> None:
    raise ValueError(f"{token} is not a JSON value")


def judge_collection(path: Path, now: datetime, failures: list[str]) -> None:
    try:
        collection = json.loads(
            path.read_text(encoding="utf-8"),
            object_pairs_hook=collection_object,
            parse_constant=invalid_json_constant,
        )
    except FileNotFoundError:
        failures.append("live qualification requires collection.json")
        return
    except (OSError, ValueError, RecursionError):
        failures.append("collection record is unreadable or malformed JSON")
        return

    if not isinstance(collection, dict):
        failures.append("collection record must be a JSON object")
    elif collection.get("live") is not True:
        failures.append("collection record must have live set to true")
    elif collection.get("status") != "collected":
        failures.append("evidence collection did not complete")
    else:
        state = freshness_state(collection, now, CORRECTNESS_FRESHNESS)
        if state == "malformed":
            failures.append("collection completion timestamp is missing or malformed")
        elif state == "future":
            failures.append("collection completion is future-dated")
        elif state == "stale" or collection.get("stale") is True:
            failures.append("collection completion is stale")


def load_expected(root: Path, failures: list[str], unavailable: list[str]) -> tuple[str | None, dict[str, str] | None]:
    expected = None
    manifest = None
    expected_path = root / "expected_sha"
    manifest_path = root / "expected_revisions.json"
    if expected_path.exists():
        raw = expected_path.read_text().strip()
        if not raw:
            failures.append("expected serving revision is empty")
        elif not valid_sha(raw):
            failures.append("expected serving revision is not an exact source SHA")
        else:
            expected = raw
    if manifest_path.exists():
        try:
            document = json.loads(manifest_path.read_text())
        except json.JSONDecodeError:
            failures.append("authorized per-role revision manifest is malformed")
            document = None
        if document is not None:
            if not isinstance(document, dict) or not document:
                failures.append("authorized per-role revision manifest is ambiguous")
            else:
                parsed = {}
                for role, sha in document.items():
                    if role not in KNOWN_ROLES or not valid_sha(sha):
                        failures.append("authorized per-role revision manifest is malformed")
                        parsed = {}
                        break
                    parsed[role] = sha
                if parsed:
                    missing = [role for role in REQUIRED_ROLES if role not in parsed]
                    if missing:
                        failures.append("authorized per-role revision manifest is incomplete")
                    else:
                        manifest = parsed
    if expected is None and manifest is None and not failures:
        unavailable.append("expected_sha")
        failures.append("expected serving revision is unavailable")
    if expected and manifest:
        if any(manifest[role] != expected for role in REQUIRED_ROLES):
            failures.append("expected serving revision contradicts the authorized per-role manifest")
    return expected, manifest


def load_roles(readback, failures: list[str]) -> tuple[dict[str, dict], str | None]:
    envelope_observed = None
    rows = None
    if isinstance(readback, list):
        rows = readback
    elif isinstance(readback, dict) and isinstance(readback.get("roles"), list):
        rows = readback["roles"]
        envelope_observed = readback.get("observed_at")
        if envelope_observed is not None and parse_time(envelope_observed) is None:
            failures.append("serving readback timestamp is malformed")
    else:
        failures.append("serving readback has an unexpected shape")
        return {}, None
    roles: dict[str, dict] = {}
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("role"), str) or not row["role"]:
            failures.append("serving readback contains a malformed role record")
            continue
        role = row["role"]
        if role not in KNOWN_ROLES:
            failures.append(f"unknown serving role {role}")
            continue
        if role in roles:
            previous = roles[role]
            if previous != row:
                failures.append(f"{role} serving observations are contradictory")
            else:
                failures.append(f"{role} serving observations are duplicated")
            continue
        roles[role] = row
    return roles, envelope_observed if isinstance(envelope_observed, str) else None


def container_count(row: dict) -> int | None:
    if "container_count" not in row:
        return None
    value = row["container_count"]
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def role_observation(row: dict, envelope_observed: str | None) -> dict:
    observed = dict(row)
    if "observed_at" not in observed and envelope_observed:
        observed["observed_at"] = envelope_observed
    return observed


def judge_role_freshness(role: str, row: dict, now: datetime, failures: list[str]) -> bool:
    state = freshness_state(row, now, CORRECTNESS_FRESHNESS)
    if state == "malformed":
        failures.append(f"{role} observation timestamp is missing or malformed")
        return False
    if state == "future":
        failures.append(f"{role} observation is future-dated")
        return False
    if state == "stale" or row.get("stale") is True:
        failures.append(f"{role} observation is stale")
        return False
    return True


def load_operational(root: Path, name: str, label: str, warnings: list[str], unavailable: list[str]):
    try:
        value = read_json(root, name)
    except Unavailable:
        unavailable.append(name)
        warnings.append(f"{label} observation is unavailable")
        return None
    if value is None or not isinstance(value, dict) or not value:
        unavailable.append(name.replace(".json", ""))
        warnings.append(f"{label} observation is unavailable")
        return None
    return value


def judge(root: Path, live: bool = False) -> dict:
    failures: list[str] = []
    warnings: list[str] = []
    unavailable: list[str] = []
    notes: list[str] = []

    collection_path = root / "collection.json"
    # Select live mode before parsing so damaged collector output cannot enable the fixture clock.
    live = live or collection_path.exists() or collection_path.is_symlink()

    try:
        now = observation_now(root, live)
    except Unavailable as exc:
        now = datetime.now(timezone.utc)
        failures.append(str(exc))

    if live:
        judge_collection(collection_path, now, failures)

    expected, manifest = load_expected(root, failures, unavailable)

    disabled = set()
    disabled_path = root / "disabled_roles.json"
    if disabled_path.exists():
        try:
            document = json.loads(disabled_path.read_text())
        except json.JSONDecodeError:
            failures.append("disabled role list is malformed")
            document = None
        if document is not None:
            if (
                not isinstance(document, list)
                or any(not isinstance(role, str) or role not in KNOWN_ROLES for role in document)
                or len(document) != len(set(document))
            ):
                failures.append("disabled role list is malformed")
            else:
                disabled = set(document)
                if any(role in REQUIRED_ROLES for role in disabled):
                    failures.append("required serving roles cannot be disabled")

    try:
        readback = read_json(root, "readback.json")
    except Unavailable as exc:
        readback = []
        unavailable.append(str(exc))
        failures.append("serving readback is unavailable")

    roles, envelope_observed = load_roles(readback, failures)
    observed_sources = set()
    for role in REQUIRED_ROLES:
        if role in disabled:
            continue
        row = roles.get(role)
        if row is None:
            failures.append(f"{role} serving identity is unavailable")
            continue
        observed = role_observation(row, envelope_observed)
        if not judge_role_freshness(role, observed, now, failures):
            continue
        count = container_count(row)
        if "container_count" in row and count is None:
            failures.append(f"{role} container count is malformed")
            continue
        if count is None:
            failures.append(f"{role} running container count is missing")
            continue
        if count != 1:
            failures.append(f"{role} does not have exactly one running container")
            continue
        source = row.get("source")
        health = row.get("health")
        if not valid_sha(source):
            failures.append(f"{role} serving revision is unavailable")
        else:
            observed_sources.add(source)
            want = manifest[role] if manifest else expected
            if want and source != want:
                failures.append(f"{role} serving revision does not match the expected source")
        if not isinstance(health, str) or health not in ROLE_HEALTH:
            failures.append(f"{role} health is unavailable")
        elif health != "healthy":
            failures.append(f"{role} health is {health}")
        notes.append(f"role {role}: source {source or 'unavailable'}, health {health or 'unavailable'}")

    for role in OPTIONAL_ROLES:
        if role in disabled:
            notes.append(f"role {role}: disabled")
            continue
        row = roles.get(role)
        if row is None:
            warnings.append(f"{role} serving identity was not observed")
            continue
        observed = role_observation(row, envelope_observed)
        state = freshness_state(observed, now, CORRECTNESS_FRESHNESS)
        if state != "current" or observed.get("stale") is True:
            warnings.append(f"{role} observation is {state if state != 'current' else 'stale'}")
        count = container_count(row)
        if "container_count" in row and count is None:
            warnings.append(f"{role} container count is malformed")
            continue
        if count is None:
            warnings.append(f"{role} running container count is missing")
        elif count != 1:
            warnings.append(f"{role} does not have exactly one running container")
        source = row.get("source")
        health = row.get("health")
        if role != "meilisearch":
            if not valid_sha(source):
                warnings.append(f"{role} serving identity is unavailable")
            else:
                observed_sources.add(source)
                want = manifest[role] if manifest and role in manifest else expected
                if want and source != want:
                    failures.append(f"{role} serving revision does not match the expected source")
        if health not in ("healthy", "none"):
            warnings.append(f"{role} health is {health or 'unavailable'}")

    if manifest is None and len(observed_sources) > 1:
        failures.append("serving roles do not share one exact source revision")

    for name, key, want in (("health.json", "status", "ok"), ("ready.json", "status", "ready")):
        try:
            document = read_json(root, name)
        except Unavailable as exc:
            unavailable.append(str(exc))
            failures.append(f"{name} is unavailable")
            continue
        if not isinstance(document, dict):
            failures.append(f"{name} is not an object")
            continue
        if document.get("observation") == "unavailable":
            unavailable.append(name)
            failures.append(f"{name} observation is unavailable")
            continue
        state = freshness_state(document, now, CORRECTNESS_FRESHNESS)
        if state == "malformed":
            failures.append(f"{name} observation timestamp is missing or malformed")
            continue
        if state == "future":
            failures.append(f"{name} observation is future-dated")
            continue
        if state == "stale" or document.get("stale") is True:
            failures.append(f"{name} observation is stale")
            continue
        if document.get(key) != want:
            failures.append(f"{name} did not report {want}")

    storage = load_operational(root, "storage.json", "storage pressure", warnings, unavailable)
    if isinstance(storage, dict):
        if storage.get("observation") == "unavailable":
            unavailable.append("storage")
            warnings.append("storage pressure observation is unavailable")
        else:
            state = freshness_state(storage, now, OPERATIONAL_FRESHNESS)
            if state == "malformed":
                unavailable.append("storage")
                warnings.append("storage pressure observation is malformed")
            elif state in ("stale", "future") or storage.get("stale") is True:
                warnings.append("storage pressure observation is stale")
            level = storage.get("level")
            if level not in STORAGE_LEVELS:
                unavailable.append("storage")
                warnings.append("storage pressure observation is unavailable")
            elif level != "normal":
                warnings.append(f"storage pressure is {level}")

    workers = load_operational(root, "workers.json", "scheduler or worker progress", warnings, unavailable)
    if isinstance(workers, dict):
        if workers.get("observation") == "unavailable":
            unavailable.append("workers")
            warnings.append("scheduler or worker progress observation is unavailable")
        else:
            state = freshness_state(workers, now, OPERATIONAL_FRESHNESS)
            if state == "malformed":
                unavailable.append("workers")
                warnings.append("scheduler or worker progress observation is malformed")
            elif state in ("stale", "future") or workers.get("stale") is True:
                warnings.append("scheduler or worker progress observation is stale")
            progressing = workers.get("progressing")
            idle = workers.get("idle")
            if progressing is False and idle is not True:
                warnings.append("worker progress is delayed")
            elif progressing is not True and idle is not True:
                warnings.append("scheduler or worker progress observation is unavailable")
            coverage = workers.get("coverage")
            if coverage != "complete":
                warnings.append(f"worker monitoring coverage is {coverage or 'unavailable'}")

    coverage = load_operational(root, "coverage.json", "monitoring coverage", warnings, unavailable)
    if isinstance(coverage, dict):
        if coverage.get("observation") == "unavailable":
            unavailable.append("coverage")
            warnings.append("monitoring coverage observation is unavailable")
        else:
            state = freshness_state(coverage, now, OPERATIONAL_FRESHNESS)
            if state == "malformed":
                unavailable.append("coverage")
                warnings.append("monitoring coverage observation is malformed")
            elif state in ("stale", "future") or coverage.get("stale") is True:
                warnings.append("monitoring coverage observation is stale")
            monitors = coverage.get("monitors")
            if not isinstance(monitors, list) or not monitors:
                unavailable.append("coverage")
                warnings.append("monitoring coverage observation is unavailable")
            else:
                for item in monitors:
                    if not isinstance(item, dict):
                        warnings.append("monitoring coverage observation is malformed")
                        continue
                    status = item.get("status")
                    ident = item.get("id") if isinstance(item.get("id"), str) and item.get("id") else "monitor"
                    if status not in MONITOR_STATUSES:
                        warnings.append(f"{ident} observation is unrecognized")
                    elif status in ("unavailable", "unknown"):
                        warnings.append(f"{ident} observation is {status}")
                    elif status != "healthy":
                        kind = item.get("failure_kind") or "operational"
                        if kind in ("deploy", "schema", "revision"):
                            failures.append(f"{ident} failed because of the deploy")
                        else:
                            warnings.append(f"{ident} is {status}; independent failure is not a rollback")

    correctness = "fail" if failures else "pass"
    operational = "warning" if warnings or unavailable else "ok"
    return {
        "correctness": correctness,
        "operational": operational,
        "expected_sha": expected,
        "expected_revisions": manifest,
        "failures": failures,
        "warnings": warnings,
        "unavailable": unavailable,
        "notes": notes,
    }


def safe_judge(root: Path, live: bool = False) -> dict:
    try:
        return judge(root, live=live)
    except Exception as exc:  # Fail closed on unexpected malformed evidence.
        return {
            "correctness": "fail",
            "operational": "warning",
            "expected_sha": None,
            "expected_revisions": None,
            "failures": [f"qualification input is malformed: {exc}"],
            "warnings": ["qualification could not complete"],
            "unavailable": ["qualification"],
            "notes": [],
        }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", required=True, help="Directory of captured sanitized evidence")
    parser.add_argument("--live", action="store_true", help="Require a completed live collection and use the wall clock")
    parser.add_argument("--json", action="store_true", help="Emit the bounded structured judgment")
    args = parser.parse_args()
    result = safe_judge(Path(args.fixture), live=args.live)
    if args.json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        for line in result["notes"]:
            print(line)
        for line in result["warnings"]:
            print(f"operational warning: {line}")
        for line in result["failures"]:
            print(line)
        print(f"correctness: {result['correctness']}")
        print(f"operational: {result['operational']}")
    if result["correctness"] != "pass":
        sys.exit(1)


if __name__ == "__main__":
    main()
