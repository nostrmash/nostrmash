"""Reconcile the published aggregate evidence offline. Python 3, no credentials."""
import csv
import io
import re
from collections import Counter, defaultdict
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import lifecycle
import lifecycle_abuse
import lifecycle_funding
import lifecycle_profiles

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


def expiry_advisory():
    start = datetime(2026, 12, 18, 10, tzinfo=timezone.utc)
    rows = []
    for i in range(148):
        families = {name: dict(allocated_bytes=100_000_000, committed_bytes=150_000_000,
                               ceiling_bytes=2_000_000_000) for name in lifecycle_funding.FAMILIES}
        families['expanded_tags']['ceiling_bytes'] = 1_150_000_000
        feed = families['feed_and_discovery']
        feed.update(allocated_bytes=100_000_000+i*400_000, committed_bytes=150_000_000+i*400_000,
                    ceiling_bytes=2_200_000_000)
        rows.append(dict(event='continuous_admission_resources', epoch='fixture',
                         observed_at=(start+timedelta(minutes=5*i)).isoformat(), families=families,
                         postgres_bytes=3_000_000_000+i*400_000, meili_bytes=7_000_000_000,
                         meili_baseline_bytes=7_000_000_000, free_bytes=500_000_000_000,
                         retained_wal_bytes=300_000_000, temporary_bytes=0))
    report = lifecycle_funding.review_expiring_caps(rows[:97], 30_000_000)
    assert report['matched_horizons_hours'] == (2, 6)
    assert report['evidence_status'] == 'provisional'
    assert len(report['families']) == 15
    feed = report['families']['feed_and_discovery']
    assert feed['gap_after_reversion_bytes'] > 0 and feed['gap_now_bytes'] == 0
    assert report['retained_adverse_week_bytes'] == 40_740_000_000
    assert report['proposed_family_caps_bytes'] == {}
    full = lifecycle_funding.review_expiring_caps(rows, 30_000_000)
    assert full['matched_horizons_hours'] == (2, 6, 12)
    assert full['evidence_status'] == 'full_horizons'
    assert full['proposed_family_caps_bytes'] == {'feed_and_discovery': 1_850_000_000}
    assert full['comparable_forecasts'] >= 24
    assert set(full['families']['feed_and_discovery']['peak_stress_by_horizon_bytes']) == {2, 6, 12}


def model():
    lifecycle.checks()
    lifecycle_profiles.checks()
    with redirect_stdout(io.StringIO()) as buf:
        lifecycle.report()
    assert buf.getvalue() == (DOCS / 'scenarios.csv').read_text()
    assert len(read('scenarios')) == 1008


def independent_abuse_reviews():
    with TemporaryDirectory() as workdir:
        manifest, first, second = (Path(workdir) / name for name in ('manifest.csv', 'first.csv', 'second.csv'))
        manifest.write_text('observation,event,actor,day,cluster,cohort,candidate,effects\n'
                            'o1,e1,a1,d1,c1,new_signer,1,p1\n'
                            'o2,e1,a1,d1,c1,new_signer,1,p1\n'
                            'o3,e2,a2,d2,c2,creator,1,p2\n'
                            'o4,e3,a3,d3,c3,known_automation,1,p3\n')
        first.write_text('event,label\ne1,legitimate\ne2,unwanted\ne3,legitimate\n')
        second.write_text('event,label\ne1,unwanted\ne2,unwanted\n')
        result = lifecycle_abuse.compare_reviews(manifest, (first, second))
        assert result['observations'] == 4 and result['distinct_events'] == 3
        assert result['review_comparison'] == {'disputed': 1, 'agreed_unwanted': 1, 'missing_review': 1}
        assert result['cohorts']['new_signer']['observed_precision_bounds'] == [0, 1]
        assert result['cohorts']['creator']['observed_precision_bounds'] == [1, 1]
        assert not result['enforcement_ready']
        second.write_text('event,label\ne1,unwanted\ne1,legitimate\n')
        try:
            lifecycle_abuse.compare_reviews(manifest, (first, second))
        except ValueError:
            pass
        else:
            raise AssertionError('duplicate label from one reviewer counted as independent')


if __name__ == '__main__':
    samples()
    catalogs()
    expiry_advisory()
    model()
    independent_abuse_reviews()
    print('Reconciled kinds, window/origin aggregates, catalogs, budgets and policy scenarios.')
