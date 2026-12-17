"""Reconcile sanitized, same-policy continuous observer resource reports."""
import argparse
import json
from datetime import datetime
from pathlib import Path

GB = 1_000_000_000
FAMILIES = set(('canonical', 'claims', 'relay', 'graph_edges', 'graph_lists', 'graph_history',
                'expanded_tags', 'hashtags', 'urls', 'references', 'profiles', 'feed_and_discovery',
                'queues', 'historical_projections', 'sql_search'))
WINDOWS_HOURS = (2, 6, 12)
MATCH_SECONDS = 360
ADVERSE_WEEK = 40_740_000_000


def evaluate(rows, engine_drain, recovery_increment=0):
    if min(engine_drain, recovery_increment) < 0:
        raise ValueError('negative outstanding space')
    points = [(datetime.fromisoformat(r['observed_at']), r) for r in rows
              if r.get('event') == 'continuous_admission_resources']
    if any(at.utcoffset() is None for at, _ in points):
        raise ValueError('resource reports must have explicit offsets')
    points.sort(key=lambda pair: pair[0])
    if len({at for at, _ in points}) != len(points):
        raise ValueError('duplicate resource report timestamp')
    if len(points) < 4:
        raise ValueError('insufficient resource reports')
    now, latest = points[-1]
    if set(latest['families']) != FAMILIES:
        raise ValueError('family inventory changed')
    matches = {}
    for hours in WINDOWS_HOURS:
        target = hours*3600
        earlier, sample = min(points[:-1], key=lambda pair: abs((now-pair[0]).total_seconds()-target))
        elapsed = (now-earlier).total_seconds()
        if abs(elapsed-target) > MATCH_SECONDS or sample['epoch'] != latest['epoch']:
            raise ValueError(f'no comparable {hours}-hour report')
        if set(sample['families']) != FAMILIES:
            raise ValueError('family inventory changed')
        matches[hours] = (sample, elapsed)

    def peak_week(latest_value, history):
        slopes = {h: (latest_value-history(r))*86400/elapsed for h, (r, elapsed) in matches.items()}
        return slopes, 14*max(0, *slopes.values())

    report = {}
    commitments = engine_drain
    for name in sorted(FAMILIES):
        row = latest['families'][name]
        reserved = row['committed_bytes']-row['allocated_bytes']
        if reserved < 0:
            raise ValueError('negative family commitment')
        for previous, _ in matches.values():
            old = previous['families'][name]
            if old['ceiling_bytes'] != row['ceiling_bytes'] or old['committed_bytes']-old['allocated_bytes'] != reserved:
                raise ValueError(f'family policy changed within comparison for {name}')
        commitments += reserved
        rates, week = peak_week(row['allocated_bytes'], lambda r: r['families'][name]['allocated_bytes'])
        stress = round(row['committed_bytes']+week)
        report[name] = dict(cap_bytes=row['ceiling_bytes'], stress_bytes=stress,
                            gap_bytes=max(0, stress-row['ceiling_bytes']),
                            daily_rates_B={h: round(v) for h, v in rates.items()})

    def durable(r):
        return r['postgres_bytes']+r['meili_bytes']

    _, week = peak_week(durable(latest), durable)
    stress_floor = max(ADVERSE_WEEK, round(week))
    stock = durable(latest)+commitments
    return dict(observed_at=now.isoformat(), families=report, durable_committed_bytes=stock,
                adverse_week_bytes=stress_floor, recovery_increment_bytes=recovery_increment,
                transition_headroom_bytes=55*GB-stock-stress_floor-recovery_increment,
                engine_headroom_after_drain_bytes=latest['meili_baseline_bytes']+3*GB-latest['meili_bytes']-engine_drain,
                lowest_available_bytes=min(r['free_bytes'] for _, r in points if r['epoch'] == latest['epoch']),
                max_reported_wal_bytes=max(r['retained_wal_bytes'] for _, r in points if r['epoch'] == latest['epoch']),
                max_reported_temp_bytes=max(r['temporary_bytes'] for _, r in points if r['epoch'] == latest['epoch']))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('observer_jsonl', type=Path)
    parser.add_argument('--engine-drain', type=int, required=True)
    parser.add_argument('--recovery-increment', type=int, default=0)
    args = parser.parse_args()
    with args.observer_jsonl.open() as source:
        rows = [json.loads(line) for line in source if line.strip()]
    print(json.dumps(evaluate(rows, args.engine_drain, args.recovery_increment), indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
