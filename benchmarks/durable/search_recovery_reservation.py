#!/usr/bin/env python3
"""Price one sequential Meilisearch recovery rehearsal from a matched live cut."""

import argparse
import json
from decimal import Decimal

GB = 1_000_000_000
DATA_LIMIT = 5_200_000_000
ARCHIVE_LIMIT = 5_300_000_000
SCRATCH_LIMIT = 550_000_000
CONTROL_LIMIT = 150_000_000
HOST_WAL_ALLOWANCE = 800_000_000
ORDINARY_COMMITMENT = 1_680_000_000
ADVERSE_WEEK = 40_740_000_000
TRANSITION_LIMIT = 55 * GB
PHYSICAL_RESERVE = 100 * GB
NORMAL_DURABLE_LIMIT = 330 * GB


def evaluate(*, postgres, engine, free, source_logical, source_allocated, retained_wal):
    if min(postgres, engine, free, source_logical, source_allocated) <= 0 or retained_wal < 0:
        raise ValueError('a complete, positive matched resource cut is required')
    recovery_peak = DATA_LIMIT + ARCHIVE_LIMIT + SCRATCH_LIMIT + CONTROL_LIMIT + HOST_WAL_ALLOWANCE
    ordinary_peak = postgres + engine + ORDINARY_COMMITMENT + ADVERSE_WEEK
    # The current volumes and retained WAL already consumed space in `free`.
    # Count only unspent ordinary future allocations and the entire new peak.
    physical_after_reserve = free - PHYSICAL_RESERVE - ORDINARY_COMMITMENT - ADVERSE_WEEK - recovery_peak
    return {
        'source_logical_bytes': source_logical,
        'source_allocated_bytes': source_allocated,
        'observed_wal_already_allocated_bytes': retained_wal,
        'capture_or_extract_cap_bytes': DATA_LIMIT,
        'snapshot_cap_bytes': ARCHIVE_LIMIT,
        'scratch_cap_bytes': SCRATCH_LIMIT,
        'controls_cap_bytes': CONTROL_LIMIT,
        'additional_host_wal_pressure_allowance_bytes': HOST_WAL_ALLOWANCE,
        'ordinary_adverse_allowance_bytes': ADVERSE_WEEK,
        'ordinary_commitment_bytes': ORDINARY_COMMITMENT,
        'current_ordinary_margin_bytes': TRANSITION_LIMIT - ordinary_peak,
        'normal_durable_margin_bytes': NORMAL_DURABLE_LIMIT - postgres - engine,
        'independent_reservation_bytes': recovery_peak,
        'reserve_retained_bytes': PHYSICAL_RESERVE,
        'physical_margin_after_all_future_charges_bytes': physical_after_reserve,
        'measured_source_fits_capture_assumption': max(source_logical, source_allocated) <= DATA_LIMIT,
        'ordinary_and_physical_limits_fit': ordinary_peak <= TRANSITION_LIMIT and physical_after_reserve >= 0,
    }


def gb(value):
    exact = Decimal(value) * GB
    if not exact.is_finite() or exact < 0 or exact != int(exact):
        raise argparse.ArgumentTypeError('use positive decimal GB with up to nine fractional digits')
    return int(exact)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ('postgres', 'engine', 'free', 'source-logical', 'source-allocated', 'retained-wal'):
        parser.add_argument('--' + key, type=gb, required=True, metavar='GB')
    print(json.dumps(evaluate(**vars(parser.parse_args())), indent=2, sort_keys=True))
