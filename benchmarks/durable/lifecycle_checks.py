"""Reconcile the published aggregate evidence offline. Python 3, no credentials."""
import csv
import io
import re
from collections import Counter, defaultdict
from contextlib import redirect_stdout
from pathlib import Path

import lifecycle

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DOCS = ROOT / 'docs/design/lifecycle'


def read(name):
    with (DOCS / (name + '.csv')).open(newline='') as source:
        rows = list(csv.DictReader(source))
        assert rows and all(None not in row and None not in row.values() for row in rows)
        return rows


def by_kind(name):
    groups = defaultdict(Counter)
    for row in read(name):
        kind = int(row.pop('kind'))
        row.pop('UTC' if name == 'windows' else 'bucket')
        if name == 'windows':
            assert int(row['ids']) < 401
        groups[kind].update({k: int(v or 0) for k, v in row.items()})
    return groups


def samples():
    source = (ROOT / 'internal/config/config.go').read_text()
    default = source.split('var defaultFilterGroupKinds = []int{', 1)[1].split('}', 1)[0]
    kinds = list(map(int, re.findall(r'\d+', default)))
    sql = (HERE / 'lifecycle_sample.sql').read_text().split('unnest(ARRAY[')[1].split(']')[0]
    assert kinds == list(map(int, re.findall(r'\d+', sql))) and len(set(kinds)) == 58
    a, b = by_kind('windows'), by_kind('origins')
    assert set(a) == set(b) <= set(kinds)
    for k in a:
        assert all(v == b[k][field] for field, v in a[k].items() if field != 'authors')
    windows = Counter()
    for row in read('windows'):
        windows[row['UTC']] += int(row['ids'])
    assert len(windows) == 8 and min(windows.values()) == 444 and max(windows.values()) == 713
    measured = sum(a.values(), Counter())
    assert [measured[f] for f in ('ids', 'sightings', 'claims', 'tags', 'queued', 'winners',
                                  'old', 'linked', 'sole', 'clipped')] == [
                                      4577, 6833, 21446, 4795, 2769, 1340, 507, 14, 2538, 0]
    churn = sum((a[k] for k in (0, 3, 10002, 30311)), Counter())
    assert [churn[f] for f in ('ids', 'queued', 'busy', 'busy_q', 'body', 'repeat_q')] == [
        4086, 2762, 2007, 2007, 833, 828]
    ledger = [[v.strip() for v in line.strip('|').split('|')]
              for line in (DOCS / 'kinds.md').read_text().splitlines() if re.match(r'^\| \d', line)]
    assert [int(r[0]) for r in ledger] == kinds
    for r in ledger:
        t = a[int(r[0])]
        n = t['ids']
        assert list(map(int, r[8:14]+r[15:18])) == [t[f] for f in (
            'ids', 'authors', 'old', 'queued', 'winners', 'near', 'sightings', 'claims', 'tags')]
        if n:
            proxy = (t['json']+t['content']+1391*n+1161*t['sightings']
                     +293*t['claims']+395*t['tags'])
            assert int(r[14]) == round(t['json']/n) and int(r[18]) == round(proxy/n)
        else:
            assert r[14] == r[18] == '—'


def catalogs():
    rel, idx, budgets = read('relations'), read('indexes'), read('funding')
    assert len(set(r['relation'] for r in rel)) == len(rel) == 237
    assert {r['relation'] for r in rel if not r['now_B']} == {'follow_budget'}
    assert len(set(i['index'] for i in idx)) == len(idx) == 468
    assert len([i for i in idx if i['old_MB']]) == 100
    assert {i['relation'] for i in idx} <= {r['relation'] for r in rel if r['now_B']}
    assert round(sum(int(r['now_B'] or 0) for r in rel)/1e9, 6) == 2.377785
    assert round(sum(float(r['old_MB']) for r in rel)/1e3, 3) == 402.919
    assert len(budgets) == 15
    assert sum(int(r['committed_B'])-int(r['allocated_B']) for r in budgets) == 1_650_000_000
    for r in budgets:
        peak = max(0, *(float(r[w+'_MB_day']) for w in ('2h', '6h', '12h')))
        stress = int(r['committed_B'])/1e9 + 14*peak/1e3
        assert abs(stress - float(r['stress_7d_GB'])) < .00006
        assert abs(int(r['ceiling_B'])/1e9 - stress - float(r['margin_GB'])) < .00006


def model():
    lifecycle.checks()
    with redirect_stdout(io.StringIO()) as buf:
        lifecycle.report()
    assert buf.getvalue() == (DOCS / 'scenarios.csv').read_text()
    assert len(read('scenarios')) == 1008


if __name__ == '__main__':
    samples()
    catalogs()
    model()
    print('Reconciled kinds, window/origin aggregates, catalogs, budgets and policy scenarios.')
