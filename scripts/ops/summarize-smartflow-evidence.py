#!/usr/bin/env python3
"""Summarize private producer COPY output without signing a coverage assertion."""

import csv
import json
import re
import sys
from collections import Counter, defaultdict


def summarize(rows):
    report = {"coverage": "typed_and_signed_sources_only", "unclassified": {}}
    unresolved_groups = {"draft_metadata", "contest_drafts", "unbounded_signed_tags"}
    found = defaultdict(set)
    unresolved = Counter()
    seen = 0
    for row in rows:
        record, owner, source, value = (row[k] for k in ("record", "owner", "source", "value"))
        if record == "snapshot" and source == report["coverage"] and "snapshot_at" not in report:
            report["snapshot_at"] = value
        elif record == "unclassified" and source in unresolved_groups:
            report["unclassified"][source] = int(value)
        elif record == "reference" and owner in ("creator", "financial", "user_references"):
            seen += 1
            if seen > 120001:
                raise ValueError("producer report exceeded the bounded COPY limit")
            if re.fullmatch(r"[0-9a-f]{64}", value):
                found[owner].add(value)
            else:
                unresolved[(owner, source)] += 1
        else:
            raise ValueError("producer report record is invalid")
    if "snapshot_at" not in report or set(report["unclassified"]) != unresolved_groups:
        raise ValueError("producer report did not include its snapshot and unresolved source counts")
    report["truncated"] = seen == 120001
    report["producers"] = [
        {"owner": owner, "event_count": len(ids), "event_ids": sorted(ids)}
        for owner, ids in sorted(found.items())
    ]
    report["unresolved_sources"] = [
        {"owner": owner, "source": source, "rows": count}
        for (owner, source), count in sorted(unresolved.items())
    ]
    return report


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: summarize-smartflow-evidence.py <private-copy.csv>")
    with open(sys.argv[1], newline="", encoding="utf-8") as source:
        print(json.dumps(summarize(csv.DictReader(source)), separators=(",", ":")))
