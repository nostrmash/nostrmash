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
    """Describe labelled samples. Population inference needs the sampling weights
    and a cluster-aware analysis, so repeated observations cannot inflate power.
    """
    with path.open(newline='') as source:
        rows = list(csv.DictReader(source))
    if len(rows) > MAX_ROWS:
        raise ValueError('shadow input exceeds the row budget')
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
    parser.add_argument('--observed-pressure', action='store_true')
    args = parser.parse_args()
    if args.input.stat().st_size > MAX_INPUT_BYTES:
        parser.error('shadow input exceeds the byte budget')
    print(json.dumps((observed_pressure if args.observed_pressure else evaluate)(args.input),
                     indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
