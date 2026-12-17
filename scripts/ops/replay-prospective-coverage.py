#!/usr/bin/env python3
"""Compare already-accepted observations offline. Input uses private aliases.

This replays an observed trace in receipt order. It estimates conditional
coverage over the supplied trace and cannot infer events never observed.
"""
import argparse
import collections
import hashlib
import json
from pathlib import Path


def included(key, percent):
    return int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], "big") * 100 < percent * (1 << 64)


def replay(events, protected, optional_percent, bound_state):
    stored = set()
    winners = {}
    seen_authors = set()
    counts = collections.Counter()
    covered = collections.defaultdict(set)
    protected_missing = set()
    for e in events:
        event_id, author, kind = e["id"], e["author"], e["kind"]
        existing = e.get("existing", False)
        promised = existing or e.get("required", False) or author in protected or e.get("lookup", False)
        if event_id in stored:
            continue
        # Input classifies prospective omissions ahead of replay. A protected
        # parent or graph dependency must be marked by the caller.
        ambient_root = e.get("ambient_root", False) and kind == 1
        ambient_state = bound_state and e.get("ambient_state", False) and kind in (0, 3, 10002)
        if (ambient_root or ambient_state) and not promised and not included(author, optional_percent):
            counts["optional_omissions"] += 1
            continue
        missing = set(e.get("parents", ())) - stored
        if missing:
            covered["ancestor_gaps"].update(missing)
            if promised:
                protected_missing.update(missing)
        # A target-only acceptance becomes ineligible when all eligible
        # targets disappear. Author-authorized replies may still be partial.
        if not existing and e.get("target_only", False) and not stored.intersection(e.get("targets", ())):
            counts["lost_target_admissions"] += 1
            if promised:
                protected_missing.add(event_id)
            continue
        stored.add(event_id)
        seen_authors.add(author)
        if not existing:
            counts["insertions"] += 1
            counts["gross_source_bytes"] += e.get("source_bytes", 0)
        if kind in (1, 1111):
            covered["content"].add(event_id)
            if e.get("parents") and not missing:
                covered["connected"].add(event_id)
        if e.get("search_candidate", False):
            covered["search_candidates"].add(event_id)
        if e.get("targets") and stored.intersection(e["targets"]):
            covered["contributors"].add(author)
        if "coordinate" in e:
            coordinate = (author, kind, e["coordinate"])
            previous = winners.get(coordinate)
            if previous is None or (-e["authored_at"], event_id) < (-previous["authored_at"], previous["id"]):
                winners[coordinate] = e
    for (author, kind, _), event in winners.items():
        covered["current_winners"].add(event["id"])
        if kind == 3:
            covered["edges"].update((author, followed) for followed in event.get("follows", ()))
            # The same edge may carry a different signed witness.
            covered["witnesses"].update((author, followed, event["id"]) for followed in event.get("follows", ()))
    covered["identities"].update(seen_authors)
    counts["protected_gaps"] = len(protected_missing)
    return counts, covered


def compare(trace):
    events = trace["events"]
    if any(a["receipt_order"] >= b["receipt_order"] for a, b in zip(events, events[1:])):
        raise ValueError("receipt_order must strictly increase")
    roster = set(trace["protected_authors"])
    _, control = replay(events, roster, 100, False)
    results = []
    fractions = (100, 75, 50, 25, 10, 0)
    for bound_state in (False, True):
        for fraction in fractions:
            counts, candidate = replay(events, roster, fraction, bound_state)
            lost = {k: len(ids - candidate[k]) for k, ids in sorted(control.items()) if k != "ancestor_gaps"}
            results.append(dict(optional_percent=fraction, bound_state=bound_state, **counts,
                                lost=lost, new_ancestor_gaps=len(candidate["ancestor_gaps"] - control["ancestor_gaps"])))
    return results


def shadow_relay_assessment(rows):
    """Report within comparable measured cohorts. No off-slot inference."""
    outcomes = []
    for row in rows:
        sufficient = (row["matched_days"] >= 14 and row["missing_fraction"] <= .05
                      and min(row["attempts"], row["control_attempts"]) >= 10_000
                      and row["same_pin_and_failure_class"] and abs(row["score_delta"]) <= 5
                      and row["same_time_on_air"])
        yield_rate = row["useful_exclusive"] / max(1, row["attempts"])
        control_rate = row["control_useful_exclusive"] / max(1, row["control_attempts"])
        # Positive evidence needs an observed control with measurable value.
        advances = (sufficient and control_rate > 0 and yield_rate >= 1.15 * control_rate
                    and row["bytes_per_useful"] <= row["control_bytes_per_useful"]
                    and not row["protected_loss"] and not row["worse_freshness"])
        outcomes.append(dict(slot=row["slot"], per_1000=1000 * yield_rate, control_per_1000=1000 * control_rate,
                             decision="candidate_requires_review" if advances else
                             ("keep" if sufficient else "insufficient_comparable_evidence")))
    return outcomes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    args = parser.parse_args()
    trace = json.loads(args.trace.read_text())
    print(json.dumps({"coverage": compare(trace), "relay_shadow": shadow_relay_assessment(trace.get("relay_windows", [])),
                      "sample_scope": trace["sample_scope"]}, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
