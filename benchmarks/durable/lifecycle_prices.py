"""Price the disjoint receipt sample, separate from the long-horizon stocks."""
import csv
import re
import sys
from collections import Counter

import capacity
from lifecycle_checks import DOCS, by_kind, read


def report():
    windows = by_kind('windows')
    lower = Counter()
    for row in read('windows'):
        k = int(row['kind'])
        lower[k] = max(lower[k], int(row['authors']))
    cols = ('kind parsed_6h pass_6h out_6h ordinary_duplicate_6h fixture_handler_ms_6h '
            'sample_ids signer_lower signer_upper arrived_within_hour nonqueued_share '
            'json_B content_B event_index_proxy_B origin_proxy_B receipt_proxy_B '
            'tag_proxy_B partial_proxy_B queued_json_B follow_tag_ceiling '
            'search_source_0_or_1 compact_ids wal_stress_1x_B wal_stress_3x_B '
            'wal_stress_10x_B capacity_cohort_B_per_ID').split()
    out = csv.writer(sys.stdout, lineterminator='\n')
    out.writerow(cols)
    for line in (DOCS / 'kinds.md').read_text().splitlines():
        if not re.match(r'^\| \d', line):
            continue
        row = [x.strip() for x in line.strip('|').split('|')]
        k = int(row[0])
        attempts = [int(x) if x.isdecimal() else None for x in row[4:8]]
        work = round(attempts[0]*.111, 3) if attempts[0] is not None else None
        stats = windows[k]
        n = stats['ids']
        parts = (stats['json'], stats['content'], 1391*n, 1161*stats['sightings'],
                 293*stats['claims'], 395*stats['tags'])
        cost = sum(parts)
        cohort = {0:0, 10002:1, 3:2, 1:3, 6:4, 7:4, 9735:4}.get(k, 5)
        reference = round(capacity.SCALE*capacity.WEIGHTS[cohort]*1e9/capacity.RATE)
        data = [k, *attempts, work, n, lower[k], stats['authors'], n-stats['old'],
                round(1-stats['queued']/n, 5) if n else None, *parts, cost, stats['q_bytes'],
                stats['list_tags'], n if k in (0, 1) else 0, stats['compact'],
                cost, 3*cost, 10*cost, reference]
        assert len(data) == len(cols)
        out.writerow(data)


if __name__ == '__main__':
    report()
