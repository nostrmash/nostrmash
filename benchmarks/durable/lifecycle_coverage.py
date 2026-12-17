"""Compare rolling retention on a bounded, alias-only snapshot of observed inputs."""
import argparse
import json
from collections import Counter
from pathlib import Path

DAY = 86400
MAX_ROWS = 1200
MAX_LINKS = 16
PINS = frozenset(('creator', 'proof', 'correction', 'moderation', 'finance', 'owned',
                  'winner', 'work', 'history', 'deletion', 'unknown'))
MAX_INPUT_BYTES = 2_000_000


def compare(snapshot):
    """Candidates are ordinary background roots. Unknown closure keeps data."""
    events = snapshot['events']
    if len(events) > MAX_ROWS:
        raise ValueError('cohort exceeds the bounded evidence contract')
    by_id = {row['id']: row for row in events}
    if len(by_id) != len(events):
        raise ValueError('repeated event alias in one snapshot')
    # Build closure before comparing age. Existing out-of-sample ancestors
    # are explicit and unknowns block a claim of parity.
    roots = set()
    for alias, row in by_id.items():
        if len(row['dependencies']) > MAX_LINKS or not set(row['pins']) <= PINS:
            raise ValueError('incomplete or unknown dependency description')
        if row['pins'] or row['kind'] != 1 or not row['ordinary_root'] or not row['fully_checked']:
            roots.add(alias)
    for window in (30, 90, 120):
        boundary = snapshot['cut_unix'] - window * DAY
        retained = roots | {key for key, row in by_id.items()
                            if max(row['signed_at'], row['seen_at']) >= boundary}
        queue = list(retained)
        missing = set()
        while queue:
            row = by_id[queue.pop()]
            for dependency in row['dependencies']:
                if dependency not in by_id:
                    missing.add(dependency)
                elif dependency not in retained:
                    retained.add(dependency)
                    queue.append(dependency)
        candidates = set(by_id) - retained
        losses = Counter()
        for key in candidates:
            losses.update(set(by_id[key]['observed_reads']))
        yield dict(window_days=window, input_ids=len(events), removable_in_fixture=len(candidates),
                   candidate_field_bytes=sum(by_id[k]['source_bytes'] for k in candidates),
                   preserved_ids=len(retained), external_dependency_gaps=len(missing),
                   read_hits_lost_by_surface=dict(losses),
                   coverage_complete=not missing and all(row['fully_checked'] for row in events))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('snapshot', type=Path)
    args = parser.parse_args()
    if args.snapshot.stat().st_size > MAX_INPUT_BYTES:
        parser.error('oversized coverage snapshot')
    with args.snapshot.open() as source:
        snapshot = json.load(source)
    print(json.dumps({'scope': snapshot['scope'], 'windows': list(compare(snapshot))}, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
