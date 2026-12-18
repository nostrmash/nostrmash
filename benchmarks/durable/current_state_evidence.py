"""Reconcile aggregate PG gauges with the catalog and disjoint window counts."""
import csv
from collections import defaultdict
from pathlib import Path
import re
import sys

DESIGN = Path(__file__).resolve().parents[2] / "docs/design"
PRIOR = DESIGN / 'lifecycle'
CUT = DESIGN / 'current-state' / 'public-storage.csv'


def rows(path):
    with path.open() as handle:
        return list(csv.DictReader(handle))


def gauges():
    """Only keep published storage gauges. No other metric or label is copied."""
    tables = defaultdict(dict)
    for line in sys.stdin:
        match = re.fullmatch(r'nostrmash_storage_table_(bytes|rows|index_bytes)\{table="([a-z0-9_]+)"\} ([\d.eE+-]+)\s*', line)
        if match:
            name, table, value = match.groups()
            assert name not in tables[table]
            tables[table][name] = int(float(value))
        if line.startswith(('nostrmash_storage_database_bytes ', 'nostrmash_build_info{')):
            print(line.strip(), file=sys.stderr)
    assert tables
    out = csv.writer(sys.stdout, lineterminator='\n')
    out.writerow(['relation', 'total_B', 'index_B', 'estimated_rows'])
    for table, stats in sorted(tables.items()):
        out.writerow([table, stats['bytes'], stats['index_bytes'], stats['rows']])


def compare():
    old = {r['relation']: r for r in rows(PRIOR / 'relations.csv')}
    out = csv.writer(sys.stdout, lineterminator='\n')
    out.writerow(['relation', 'total_MB', 'heap_and_toast_MB', 'index_MB',
                  'est_rows', 'B_per_est_row', 'delta_MB_since_catalog'])
    seen = set()
    for r in sorted(rows(CUT), key=lambda x: -int(x['total_B'])):
        table = r['relation']
        size, idx, n = (int(r[k]) for k in ('total_B', 'index_B', 'estimated_rows'))
        assert 0 <= idx <= size and table not in seen
        seen.add(table)
        start = old.get(table, {}).get('now_B')
        out.writerow([table, round(size/1e6, 3), round((size-idx)/1e6, 3),
                      round(idx/1e6, 3), n, round(size/n) if n > 0 else '',
                      round((size-int(start))/1e6, 3) if start else ''])


def sample():
    data = rows(PRIOR / 'windows.csv')
    assert len({r['UTC'] for r in data}) == 8
    for kind in ('0', '3', '10002', '30311', '1', 'all'):
        group = [r for r in data if kind == 'all' or r['kind'] == kind]
        sums = {field: sum(int(r[field]) for r in group) for field in
                'ids authors old queued winners json q_bytes list_tags claims clipped'.split()}
        print(kind, 'minimum_signers', max(int(r['authors']) for r in group), sums)
    assert sums['ids'] == 4577 and sums['authors'] == 2565


if __name__ == '__main__':
    if sys.argv[1:] == ['--gauges']:
        gauges()
    elif sys.argv[1:] == ['--sample']:
        sample()
    elif not sys.argv[1:]:
        compare()
    else:
        sys.exit('usage: current_state_evidence.py [--gauges|--sample]')
