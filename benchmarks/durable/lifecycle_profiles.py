"""Extend the durable stock model with deployment policy sensitivities."""
import csv
import sys
from math import isclose

import lifecycle as base
from lifecycle_windows import CREATOR_DAYS, DETAIL, STATE, rolling_stock

PROFILES = {
    'compact': 30,
    'balanced': 90,
    'archive': 90,
    'custom_180': 180,
    'custom_no_optional_discovery': 90,
}
EXCEPTION = .02
# Notes are the only ordinary signed cohort isolated in the current price
# evidence. The mixed "other" bucket is deliberately unpriced here.
SIGNED_NOTE_GB_PER_COUNT = base.c.SCALE * base.c.RAW[3] / base.c.RATE
SIGNED_VERSION_GB_PER_COUNT = tuple(base.c.SCALE * cost / base.c.RATE
                                    for cost in base.c.RAW[:3])


def estimate(day, mix, rate, profile, structural=False, avoidance=0.,
             optional_projection=0., superseded_share=0.):
    """Keep pricing separate for independent acquisition and materialisation.

    All scenarios retain the broad current graph. The archive add-on prices
    raw kind-1 signatures plus content after the creator window, with no
    claims, tags, search, discovery or provenance attached. Superseded
    versions are incremental signed losers beyond the replaced baseline.
    """
    window = PROFILES[profile]
    stock = rolling_stock(day, mix, rate, window, structural=structural)
    baseline = sum(stock.values())
    # Avoidance is an experimental cost fraction of retained aged detail.
    # Apply it before projection analysis and exclude archived evidence.
    hot = rolling_stock(min(day, 35), mix, rate, window, structural=structural)
    for family in DETAIL:
        stock[family] -= avoidance * (stock[family] - hot[family])
    avoided_acquisition = baseline - sum(stock.values())
    # The optional-only share remains unmeasured. Use zero as the main
    # case, with a sensitivity priced only on the disjoint "recent" pool.
    avoided_projection = 0.
    if profile == 'custom_no_optional_discovery':
        avoided_projection = stock['recent'] * optional_projection
        stock['recent'] -= avoided_projection
    archive = 0.
    if profile == 'archive':
        archive = (max(0, day - CREATOR_DAYS) * (1 - EXCEPTION) * mix[3]
                   * base.c.RATE * rate * SIGNED_NOTE_GB_PER_COUNT)
        # Rate is a fraction of primary cohort IDs with no current proof
        # obligation and an otherwise discarded payload. No empirical
        # incremental loser share is available yet.
        archive += (max(0, day - 30) * base.c.RATE * rate * superseded_share
                    * sum(share * cost for share, cost in zip(mix, SIGNED_VERSION_GB_PER_COUNT)))
    total = sum(stock.values()) + archive
    engine = base.ENGINE + stock['live_search'] + stock['task_growth']
    recovery = stock['recovery']
    postgres = total - engine - recovery
    host_after_stress = base.FREE - (total-base.START) - base.HOST - base.WEEK
    assert isclose(total, baseline - avoided_acquisition - avoided_projection + archive)
    return {
        'total': total, 'postgres': postgres, 'engine': engine, 'recovery': recovery,
        'state': sum(stock[k] for k in STATE),
        'acquisition_avoidance': avoided_acquisition,
        'projection_avoidance': avoided_projection, 'archive_addon': archive,
        'ceiling_margin': base.c.LIMIT-total,
        'pg_restore_stress': host_after_stress-max(0, postgres-35),
        'transition_stress': 55-total-1.68-base.WEEK,
    }


def report():
    writer = csv.writer(sys.stdout, lineterminator='\n')
    columns = estimate(0, base.c.M, 1, 'balanced').keys()
    writer.writerow(['mix', 'rate', 'profile', 'structural_hypothesis', 'avoidable_share',
                     'optional_projection_share', 'superseded_share', 'day',
                     *columns, 'annual_y9_to_y10', 'physical_plateau'])
    for label, mix in base.MIXES.items():
        for rate in (110_679/base.c.RATE, 1, 1.5, 2):
            for profile in PROFILES:
                options = (0., .1) if profile == 'custom_no_optional_discovery' else (0.,)
                versions = (0., .5) if profile == 'archive' else (0.,)
                for structural in (False, True):
                    for avoidable in (0., .1):
                        for optional in options:
                            for superseded in versions:
                                def at(day):
                                    return estimate(day, mix, rate, profile, structural, avoidable,
                                                    optional, superseded)

                                late = at(3650)['total'] - at(3285)['total']
                                for day in (*base.DAYS, 3650):
                                    writer.writerow([label, round(rate, 6), profile, int(structural),
                                                     avoidable, optional, superseded, day,
                                                     *(round(v, 3) for v in at(day).values()),
                                                     round(late, 3), 'unproved'])


def checks():
    for mix in base.MIXES.values():
        for day in (0, 30, 90, 120, 180, 1095, 3650):
            compact, balanced, archive, custom = (
                estimate(day, mix, 1, profile) for profile in
                ('compact', 'balanced', 'archive', 'custom_180')
            )
            assert compact['total'] <= balanced['total'] <= custom['total']
            assert isclose(archive['total'], balanced['total']+archive['archive_addon'])
            assert archive['engine'] == balanced['engine']
            assert archive['state'] == compact['state'] == custom['state']
            assert isclose(sum(balanced[k] for k in ('postgres', 'engine', 'recovery')),
                           balanced['total'])
            optional = estimate(day, mix, 1, 'custom_no_optional_discovery', optional_projection=.1)
            assert isclose(balanced['total']-optional['total'], optional['projection_avoidance'])
            assert optional['state'] == balanced['state'] and optional['engine'] == balanced['engine']
            defenses = estimate(day, mix, 1, 'balanced', avoidance=.1)
            assert isclose(defenses['total']+defenses['acquisition_avoidance'], balanced['total'])


if __name__ == '__main__':
    checks()
    report()
