#!/usr/bin/env python3
"""Check the operator's physical and relation worksheet before issuing a bootstrap ticket."""

import argparse
import json
from pathlib import Path


RESERVE_BYTES = 100_000_000_000
WARN_BYTES = 750_000_000
LIMIT_BYTES = 1_000_000_000
DURABLE_BYTES = 330_000_000_000
SEARCH_GROWTH_BYTES = 250_000_000
FAMILIES = {
    "canonical", "claims", "relay", "graph_edges", "graph_lists", "graph_history",
    "expanded_tags", "hashtags", "urls", "references", "profiles", "feed_and_discovery",
    "queues", "historical_projections", "sql_search", "meili",
}


def byte_count(record, key):
    value = record[key]
    if type(value) is not int or value < 0:
        raise ValueError(f"{key} must be a nonnegative byte count")
    return value


def check(ticket, observations):
    families = observations["families"]
    if not FAMILIES.issubset(families):
        raise ValueError("supply the checked allocation and growth for every storage family")
    if not ticket["epoch"] or ticket["epoch"] != observations["epoch"]:
        raise ValueError("worksheet and ticket must name the same dataset epoch")
    if not ticket["mount_id"] or ticket["mount_id"] != observations["mount_id"]:
        raise ValueError("worksheet and ticket must name the same filesystem")
    maximum = byte_count(ticket, "max_disk_bytes")
    drain = byte_count(ticket, "drain_disk_bytes")
    reserve = byte_count(ticket, "min_available_bytes")
    if not 0 < drain < maximum <= LIMIT_BYTES or reserve < RESERVE_BYTES:
        raise ValueError("invalid physical, drain or reserve budget")
    free = byte_count(observations, "available_bytes")
    other = byte_count(observations, "other_reserved_bytes")
    residual = byte_count(observations, "scratch_and_other_growth_bytes")
    additional = residual
    outstanding = byte_count(observations, "drain_scratch_bytes")
    if outstanding > residual:
        raise ValueError("drain scratch must be included in total scratch and other growth")
    warnings = []
    reasons = []
    projected = {}
    meili_budget = observations.get("meili_growth_budget")
    if meili_budget is not None:
        meili_baseline = byte_count(meili_budget, "physical_baseline_bytes")
        meili_limit = byte_count(meili_budget, "incremental_limit_bytes")
        durable_postgres = byte_count(observations, "postgres_allocated_bytes")
        if meili_baseline == 0 or not 0 < meili_limit <= SEARCH_GROWTH_BYTES or durable_postgres == 0:
            raise ValueError("invalid measured search baseline, incremental limit or PostgreSQL allocation")
    for name in sorted(families):
        family = families[name]
        allocated = byte_count(family, "allocated_bytes")
        pending = byte_count(family, "outstanding_derivation_bytes")
        ticket_growth = byte_count(family, "this_ticket_bytes")
        in_flight = byte_count(family, "in_flight_ticket_derivation_bytes")
        if in_flight > ticket_growth:
            raise ValueError(f"{name} in-flight derivation must be included in the ticket growth")
        migration_limit = min(LIMIT_BYTES, byte_count(family, "affordable_migration_ceiling_bytes"))
        projected[name] = allocated + pending + ticket_growth
        additional += pending + ticket_growth
        outstanding += pending + in_flight
        if name == "meili" and meili_budget is not None:
            growth = max(0, allocated - meili_baseline) + pending + ticket_growth
            if 4 * growth >= 3 * meili_limit:
                warnings.append(name)
            if growth >= meili_limit:
                reasons.append("meili reaches its incremental physical allocation fence")
            continue
        if projected[name] >= min(WARN_BYTES, migration_limit):
            warnings.append(name)
        if pending + ticket_growth > 0 and projected[name] >= migration_limit:
            reasons.append(f"{name} reaches its allocation fence")
    if free - other - maximum < reserve:
        reasons.append("the ticket and other commitments would breach physical reserve")
    if outstanding > drain:
        reasons.append("outstanding derivation exceeds the reserved drain bytes")
    if additional > maximum:
        reasons.append("new work, outstanding derivation and scratch exceed the ticket")
    if meili_budget is not None and durable_postgres + families["meili"]["allocated_bytes"] + additional >= DURABLE_BYTES:
        reasons.append("the ticket would reach the normal durable storage ceiling")
    return {"fits": not reasons, "reasons": reasons, "warning_families": warnings,
            "projected_family_bytes": projected, "projected_ticket_bytes": additional}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ticket", type=Path)
    parser.add_argument("worksheet", type=Path)
    arguments = parser.parse_args()
    try:
        result = check(json.loads(arguments.ticket.read_text()), json.loads(arguments.worksheet.read_text()))
    except (OSError, KeyError, TypeError, ValueError) as error:
        result = {"fits": False, "reasons": [str(error)]}
    print(json.dumps(result, sort_keys=True))
    return 0 if result["fits"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
