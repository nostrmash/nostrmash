"""Reconcile sanitized, same-policy continuous observer resource reports."""
import argparse
import json
import math
from datetime import datetime, timedelta
from pathlib import Path

GB = 1_000_000_000
FAMILIES = set(('canonical', 'claims', 'relay', 'graph_edges', 'graph_lists', 'graph_history',
                'expanded_tags', 'hashtags', 'urls', 'references', 'profiles', 'feed_and_discovery',
                'queues', 'historical_projections', 'sql_search'))
WINDOWS_HOURS = (2, 6, 12)
MATCH_SECONDS = 360
ADVERSE_WEEK = 40_740_000_000
RESOURCE_CADENCE_SECONDS = 300
APPROVED_CAPS = {'expanded_tags': 1_150_000_000, 'feed_and_discovery': 2_200_000_000}
RESTORED_CAPS = {'expanded_tags': 1_000_000_000, 'feed_and_discovery': 1_250_000_000}


def resource_points(rows):
    points = [(datetime.fromisoformat(r['observed_at']), r) for r in rows
              if r.get('event') == 'continuous_admission_resources']
    if any(at.utcoffset() is None for at, _ in points):
        raise ValueError('resource reports must have explicit offsets')
    points.sort(key=lambda pair: pair[0])
    if len({at for at, _ in points}) != len(points):
        raise ValueError('duplicate resource report timestamp')
    return points


def allocation_policy(report):
    return report['epoch'], {
        name: (row['ceiling_bytes'], row['committed_bytes']-row['allocated_bytes'])
        for name, row in report['families'].items()
    }


def durable(report):
    return report['postgres_bytes']+report['meili_bytes']


def evaluate(rows, engine_drain, recovery_increment=0, horizons=WINDOWS_HOURS):
    if min(engine_drain, recovery_increment) < 0:
        raise ValueError('negative outstanding space')
    points = resource_points(rows)
    if len(points) < 4:
        raise ValueError('insufficient resource reports')
    now, latest = points[-1]
    if set(latest['families']) != FAMILIES:
        raise ValueError('family inventory changed')
    matches = {}
    for hours in horizons:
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
        report[name] = dict(allocated_bytes=row['allocated_bytes'], committed_bytes=row['committed_bytes'],
                            reserved_bytes=reserved, cap_bytes=row['ceiling_bytes'], stress_bytes=stress,
                            gap_bytes=max(0, stress-row['ceiling_bytes']),
                            daily_rates_B={h: round(v) for h, v in rates.items()})

    rates, week = peak_week(durable(latest), durable)
    stress_floor = max(ADVERSE_WEEK, round(week))
    stock = durable(latest)+commitments
    return dict(observed_at=now.isoformat(), families=report, durable_committed_bytes=stock,
                matched_at={h: r['observed_at'] for h, (r, _) in matches.items()},
                observed_durable_daily_rates_B={h: round(v) for h, v in rates.items()},
                observed_doubled_week_bytes=round(week),
                adverse_week_bytes=stress_floor, recovery_increment_bytes=recovery_increment,
                transition_headroom_bytes=55*GB-stock-stress_floor-recovery_increment,
                engine_headroom_after_drain_bytes=latest['meili_baseline_bytes']+3*GB-latest['meili_bytes']-engine_drain,
                lowest_available_bytes=min(r['free_bytes'] for _, r in points if r['epoch'] == latest['epoch']),
                max_reported_wal_bytes=max(r['retained_wal_bytes'] for _, r in points if r['epoch'] == latest['epoch']),
                max_reported_temp_bytes=max(r['temporary_bytes'] for _, r in points if r['epoch'] == latest['epoch']))


def review_window(rows, start, end, evaluation, engine_drain, recovery_increment=0):
    """Check receipt continuity and the conditionally approved family scope."""
    if start.utcoffset() is None or end.utcoffset() is None or start >= end:
        raise ValueError('ordered review bounds require explicit offsets')
    points = resource_points(rows)
    window = [(at, row) for at, row in points if start <= at <= end]
    if not window:
        raise ValueError('no observations in the scheduled window')
    times = [start, *(at for at, _ in window), end]
    gaps = [(right-left).total_seconds() for left, right in zip(times, times[1:])]
    expected = math.floor((end-start).total_seconds()/RESOURCE_CADENCE_SECONDS)
    family_policy = allocation_policy(window[0][1])
    fixed_policy = all(allocation_policy(row) == family_policy for _, row in window)
    comparisons = []
    for ending, _ in window:
        prefix = [row for at, row in points if at <= ending]
        try:
            comparisons.append(evaluate(prefix, engine_drain, recovery_increment))
        except ValueError:
            continue
    fully_sampled = (len(window) >= max(1, expected-1) and max(gaps) <= MATCH_SECONDS
                     and fixed_policy and len(comparisons) == len(window))
    cuts = [evaluation, *comparisons]
    peaks = {}
    for name in sorted(FAMILIES):
        peak = max(cut['families'][name]['stress_bytes'] for cut in cuts)
        cap = evaluation['families'][name]['cap_bytes']
        peaks[name] = dict(cap_bytes=cap, peak_stress_bytes=peak,
                           above_cap_cuts=sum(cut['families'][name]['stress_bytes'] > cap for cut in comparisons))
    projected_caps = {name: 50_000_000 * math.ceil(row['peak_stress_bytes'] / 50_000_000)
                      for name, row in peaks.items() if row['peak_stress_bytes'] > row['cap_bytes']}
    necessary = set(projected_caps) == set(APPROVED_CAPS)
    sufficient = necessary and all(cap <= APPROVED_CAPS[name] for name, cap in projected_caps.items())
    return dict(window_start=start.isoformat(), window_end=end.isoformat(), samples=len(window),
                expected_samples=expected,
                largest_gap_seconds=round(max(gaps), 3), fully_sampled=fully_sampled,
                comparable_forecasts=len(comparisons), window_families=peaks,
                conditional_caps_necessary=necessary, conditional_caps_sufficient=sufficient,
                proposed_family_caps_bytes=projected_caps,
                aggregate_headroom_after_recovery_bytes=evaluation['transition_headroom_bytes'],
                minimum_transition_headroom_after_recovery_bytes=min(cut['transition_headroom_bytes'] for cut in cuts),
                minimum_free_bytes=min(row['free_bytes'] for _, row in window),
                maximum_wal_bytes=max(row['retained_wal_bytes'] for _, row in window),
                maximum_temp_bytes=max(row['temporary_bytes'] for _, row in window))


def compare_observed_stress(rows):
    """Compare independent same-policy intervals with the retained adverse floor."""
    points = resource_points(rows)
    latest_policy = allocation_policy(points[-1][1])
    points = [(at, row) for at, row in points if allocation_policy(row) == latest_policy]
    result = {}
    for hours in (2, 6, 12, 24, 168):
        start, previous = points[0]
        rates = []
        for at, current in points[1:]:
            elapsed = (at-start).total_seconds()
            if elapsed < hours*3600:
                continue
            if elapsed <= hours*3600+MATCH_SECONDS:
                rates.append(round((durable(current)-durable(previous))*86400/elapsed))
            start, previous = at, current
        maximum = max(rates, default=0)
        result[hours] = dict(independent_windows=len(rates), maximum_daily_bytes=maximum,
                             extrapolated_doubled_week_bytes=14*max(0, maximum))
    return dict(coverage_hours=round((points[-1][0]-points[0][0])/timedelta(hours=1), 2),
                retained_adverse_floor_bytes=ADVERSE_WEEK, intervals=result)


def review_expiring_caps(rows, engine_drain, recovery_increment=0):
    """Quantify expiry risk using periods with the currently effective policy.

    This is a forecast. The short early comparison provides an advisory while
    the 24 December owner review still needs mature evidence.
    """
    points = resource_points(rows)
    if not points:
        raise ValueError('no resource reports')
    latest_time, latest = points[-1]
    current = allocation_policy(latest)
    if set(current[1]) != FAMILIES:
        raise ValueError('family inventory changed')
    if any(current[1][family][0] != cap for family, cap in APPROVED_CAPS.items()):
        raise ValueError('the temporary policy is not in force')
    matched = [(at, row) for at, row in points if allocation_policy(row) == current]
    span_hours = (latest_time-matched[0][0]).total_seconds()/3600
    available = tuple(h for h in WINDOWS_HOURS if any(
        abs((latest_time-at).total_seconds()-h*3600) <= MATCH_SECONDS for at, _ in matched[:-1]))
    if not available:
        raise ValueError('no comparable window under the effective policy')
    horizons = available
    latest_forecast = evaluate([row for _, row in matched], engine_drain, recovery_increment, horizons)
    comparisons = [latest_forecast]
    for i, (at, _) in enumerate(matched[:-1]):
        if (latest_time-at).total_seconds() > 12*3600:
            continue
        comparable_horizons = tuple(h for h in horizons if any(
            abs((at-earlier).total_seconds()-h*3600) <= MATCH_SECONDS for earlier, _ in matched[:i]))
        # A newly available 12-hour match must not erase larger comparable
        # 2/6-hour exposures in the continuity window.
        if not comparable_horizons:
            continue
        try:
            comparisons.append(evaluate([row for _, row in matched[:i+1]], engine_drain, recovery_increment, comparable_horizons))
        except ValueError:
            continue

    families = {}
    proposal = {}
    compared_horizons = {h: sum(h in cut['matched_at'] for cut in comparisons) for h in horizons}
    for name in sorted(FAMILIES):
        latest_family = latest_forecast['families'][name]
        current_cap = latest_family['cap_bytes']
        restored_cap = RESTORED_CAPS.get(name, current_cap)
        peak = max(cut['families'][name]['stress_bytes'] for cut in comparisons)
        recent_peak_by_horizon = {}
        for cut in comparisons:
            family = cut['families'][name]
            for h, rate in family['daily_rates_B'].items():
                stress = family['committed_bytes'] + 14 * max(0, rate)
                recent_peak_by_horizon[h] = max(recent_peak_by_horizon.get(h, 0), stress)
        families[name] = dict(current_cap_bytes=current_cap, restored_cap_bytes=restored_cap,
                              allocated_bytes=latest_family['allocated_bytes'], committed_bytes=latest_family['committed_bytes'],
                              peak_stress_bytes=peak,
                              peak_stress_by_horizon_bytes=recent_peak_by_horizon,
                              gap_after_reversion_bytes=max(0, peak-restored_cap),
                              gap_now_bytes=max(0, peak-current_cap))
        if peak > restored_cap and horizons == WINDOWS_HOURS:
            proposal[name] = 50_000_000 * math.ceil(peak / 50_000_000)
    return dict(observed_at=latest_time.isoformat(), matched_horizons_hours=horizons,
                latest_matched_at=latest_forecast['matched_at'],
                comparable_forecasts_by_horizon=compared_horizons,
                same_policy_span_hours=round(span_hours, 2), comparable_forecasts=len(comparisons),
                evidence_status='full_horizons' if horizons == WINDOWS_HOURS else 'provisional',
                durable_rates_B=latest_forecast['observed_durable_daily_rates_B'],
                retained_adverse_week_bytes=latest_forecast['adverse_week_bytes'],
                proposed_family_caps_bytes=proposal,
                minimum_transition_margin_bytes=min(cut['transition_headroom_bytes'] for cut in comparisons),
                transition_margin_bytes=latest_forecast['transition_headroom_bytes'],
                meili_margin_bytes=latest_forecast['engine_headroom_after_drain_bytes'], families=families)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('observer_jsonl', type=Path)
    parser.add_argument('--engine-drain', type=int, required=True)
    parser.add_argument('--recovery-increment', type=int, default=0)
    parser.add_argument('--window-start', type=datetime.fromisoformat)
    parser.add_argument('--window-end', type=datetime.fromisoformat)
    parser.add_argument('--review-expiring-caps', action='store_true')
    args = parser.parse_args()
    with args.observer_jsonl.open() as source:
        rows = [json.loads(line) for line in source if line.strip()]
    if args.review_expiring_caps:
        if args.window_start or args.window_end:
            parser.error('expiry review uses only the current same-policy window')
        report = review_expiring_caps(rows, args.engine_drain, args.recovery_increment)
        print(json.dumps(report, indent=2, sort_keys=True))
        return
    report = evaluate(rows, args.engine_drain, args.recovery_increment)
    if args.window_start or args.window_end:
        if not (args.window_start and args.window_end):
            parser.error('specify both scheduled review bounds')
        report['review'] = review_window(rows, args.window_start, args.window_end, report,
                                         args.engine_drain, args.recovery_increment)
        report['observed_stress'] = compare_observed_stress(rows)
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
