"""Summarize bounded shadow samples with separate event, actor and effect units."""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path

COHORTS = ('new_signer', 'low_activity', 'known_automation', 'creator')
LABELS = ('legitimate', 'unwanted', 'unknown')
MAX_ROWS = 12_000
MAX_INPUT_BYTES = 2_500_000


def observed_pressure(path):
    """Reuse the released aggregate sample without imputing actor-wide labels."""
    with path.open(newline='') as source:
        rows = list(csv.DictReader(source))
    totals = Counter()
    churn = Counter()
    for r in rows:
        kind = int(r['kind'])
        if kind in (0, 3, 10002, 30311):
            churn[kind] += int(r['queued'])
        for col in ('ids', 'sightings', 'claims', 'tags', 'queued', 'body', 'repeat_q', 'near',
                    'flagged', 'text', 'shared', 'clipped'):
            totals[col] += int(r[col])
    return dict(observed=totals, purge_queued_by_kind=churn,
                sampled_windows=len({r['UTC'] for r in rows}),
                signer_window_kind_memberships=sum(int(r['authors']) for r in rows),
                reference_labels_available=False)


def evaluate(path):
    return summarize(read_csv(path))


def read_csv(path, expected_fields=None):
    if path.stat().st_size > MAX_INPUT_BYTES:
        raise ValueError('shadow input exceeds the byte budget')
    with path.open(newline='') as source:
        reader = csv.DictReader(source)
        if expected_fields is not None and (reader.fieldnames is None or
                len(reader.fieldnames) != len(expected_fields) or set(reader.fieldnames) != expected_fields):
            raise ValueError('unexpected shadow column set')
        rows = list(reader)
    if len(rows) > MAX_ROWS:
        raise ValueError('shadow input exceeds the row budget')
    if any(None in row or None in row.values() for row in rows):
        raise ValueError('shadow input row does not match the column set')
    return rows


def compare_reviews(manifest, reviewers):
    """Join blinded reviews using temporary aliases. A dispute stays unknown."""
    rows = read_csv(manifest, {'observation', 'event', 'actor', 'day', 'cluster', 'cohort', 'candidate', 'effects'})
    events = {row['event'] for row in rows}
    labels = []
    for path in reviewers:
        responses = {}
        for row in read_csv(path, {'event', 'label'}):
            event, label = row['event'], row['label']
            if event not in events or event in responses or label not in LABELS:
                raise ValueError('unexpected alias, duplicate review or invalid label')
            responses[event] = label
        labels.append(responses)
    stats = Counter()
    adjudicated = {}
    for event in events:
        left, right = (review.get(event) for review in labels)
        if left is None or right is None:
            stats['missing_review'] += 1
        elif left != right:
            stats['disputed'] += 1
        else:
            stats['agreed_' + left] += 1
        adjudicated[event] = left if left is not None and left == right else 'unknown'
    for row in rows:
        row['label'] = adjudicated[row['event']]
    return dict(summarize(rows), review_comparison=stats)


def summarize(rows):
    """Deduplicate measurements. Population inference requires sampling weights and cluster analysis."""
    observations, events, actor_days, effects = set(), {}, set(), set()
    cohorts = {cohort: Counter() for cohort in COHORTS}
    legitimate_clusters = {cohort: set() for cohort in COHORTS}
    flagged_legitimate_clusters = {cohort: set() for cohort in COHORTS}
    for r in rows:
        label, cohort = r['label'], r['cohort']
        if label not in LABELS or cohort not in COHORTS or r['candidate'] not in ('0', '1'):
            raise ValueError('unknown cohort, label, or candidate result')
        if r['observation'] in observations:
            raise ValueError('duplicate observation alias')
        if not all(r[key] for key in ('observation', 'event', 'actor', 'day', 'cluster')):
            raise ValueError('missing shadow alias')
        observations.add(r['observation'])
        actor_days.add((r['actor'], r['day']))
        effects.update(key for key in r['effects'].split('|') if key)
        facts = (cohort, label, r['candidate'], r['actor'], r['cluster'])
        prior = events.setdefault(r['event'], facts)
        if prior != facts:
            raise ValueError('incompatible labels on repeated event alias')
    for cohort, label, candidate, _, cluster in events.values():
        cohorts[cohort][f'{label}_events'] += 1
        cohorts[cohort][f'{label}_matched'] += candidate == '1'
        if label == 'legitimate':
            legitimate_clusters[cohort].add(cluster)
            if candidate == '1':
                flagged_legitimate_clusters[cohort].add(cluster)
    # Unknown predicted positives are adverse in the observed precision
    # bound. An unknown is never reclassified as a legitimate negative.
    for cohort, values in cohorts.items():
        values['reviewed_legitimate_clusters'] = len(legitimate_clusters[cohort])
        values['clusters_with_legitimate_match'] = len(flagged_legitimate_clusters[cohort])
        hits = sum(values[f'{label}_matched'] for label in LABELS)
        if hits:
            values['observed_precision_bounds'] = [values['unwanted_matched']/hits,
                (values['unwanted_matched']+values['unknown_matched'])/hits]
    return dict(observations=len(observations), distinct_events=len(events), actor_days=len(actor_days),
                effect_aliases=len(effects), clusters=len({e[-1] for e in events.values()}),
                cohorts=cohorts, enforcement_ready=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('input', type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--observed-pressure', action='store_true')
    mode.add_argument('--independent-reviews', type=Path, nargs=2, metavar=('REVIEW_A', 'REVIEW_B'))
    args = parser.parse_args()
    if args.input.stat().st_size > MAX_INPUT_BYTES:
        parser.error('shadow input exceeds the byte budget')
    if args.independent_reviews:
        if args.independent_reviews[0].samefile(args.independent_reviews[1]):
            parser.error('review files must be separate inputs')
        result = compare_reviews(args.input, args.independent_reviews)
    else:
        result = (observed_pressure if args.observed_pressure else evaluate)(args.input)
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
