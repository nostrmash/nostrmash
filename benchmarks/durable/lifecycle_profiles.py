"""Extend the durable stock model with deployment policy sensitivities."""
import argparse
import csv
import sys
from math import isclose, isfinite

import lifecycle as base
from lifecycle_windows import (CREATOR_DAYS, DEFAULT_CREATOR_SHARE,
                               DEFAULT_EXCEPTION_TAIL, DETAIL, STATE, rolling_stock)

PROFILES = {
    'compact': 30,
    'balanced': 90,
    'archive': 90,
    'custom_unlimited': 90,
    'custom_180': 180,
    'custom_no_optional_discovery': 90,
}
UNLIMITED = {'archive', 'custom_unlimited'}
OPTIONAL_PROJECTION = {'custom_no_optional_discovery', 'custom_unlimited'}
# Notes are the only ordinary signed cohort isolated in the current price
# evidence. The mixed "other" bucket is deliberately unpriced here.
SIGNED_NOTE_GB_PER_COUNT = base.c.SCALE * base.c.RAW[3] / base.c.RATE
SIGNED_VERSION_GB_PER_COUNT = tuple(base.c.SCALE * cost / base.c.RATE
                                    for cost in base.c.RAW[:3])


def estimate(day, mix, rate, profile, structural=False, avoidance=0.,
             optional_projection=0., superseded_share=0., *, custom_days=None,
             durable_ceiling=base.c.LIMIT, host_free=base.FREE, physical_reserve=100.,
             transition_ceiling=55.):
    """Keep pricing separate for independent acquisition and materialisation.

    All scenarios retain the broad current graph. The archive add-on prices
    raw kind-1 signatures plus content after the creator window, with no
    claims, tags, search, discovery or provenance attached. Superseded
    versions are incremental signed losers beyond the replaced baseline.
    """
    window = custom_days if custom_days is not None and profile == 'custom' else PROFILES[profile]
    stock = rolling_stock(day, mix, rate, window, structural=structural, separate_detail_custody=True)
    baseline = sum(stock.values())
    # Avoidance is an experimental cost fraction of aged ordinary detail.
    # Apply it before projection analysis. Creator and protected detail keep
    # their full prices independently of speculative admission improvements.
    hot = rolling_stock(min(day, 35), mix, rate, window, structural=structural, separate_detail_custody=True)
    for family in DETAIL:
        stock[family] -= avoidance * (stock[family] - hot[family])
    avoided_acquisition = baseline - sum(stock.values())
    # The optional-only share remains unmeasured. Use zero as the main
    # case, with a sensitivity priced only on the disjoint "recent" pool.
    avoided_projection = 0.
    if profile in OPTIONAL_PROJECTION:
        avoided_projection = stock['recent'] * optional_projection
        stock['recent'] -= avoided_projection
    archive = 0.
    if profile in UNLIMITED:
        creator_end = max(window, CREATOR_DAYS)
        uncovered_creator_days = (min(day, creator_end) - min(day, window)) * (1 - DEFAULT_CREATOR_SHARE)
        uncovered_older_days = max(0, day - creator_end) * (1 - DEFAULT_EXCEPTION_TAIL)
        archive = ((uncovered_creator_days + uncovered_older_days) * mix[3]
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
    host_after_stress = host_free - (total-base.START) - (base.HOST-100+physical_reserve) - base.WEEK
    assert isclose(total, baseline - avoided_acquisition - avoided_projection + archive)
    return {
        'total': total, 'postgres': postgres, 'engine': engine, 'recovery': recovery,
        'live_durable': postgres + engine,
        'state': sum(stock[k] for k in STATE),
        'historical_effects': stock['daily_and_receipts'] + stock['hourly'],
        'residual': stock['residual'],
        'authoritative_winners': stock['winners'],
        'identity_state': stock['identity'],
        'current_edges': stock['edges'],
        'current_lists': stock['lists'],
        'ordinary_canonical_detail': sum(stock[k] for k in DETAIL),
        'creator_window_detail': stock['creator_detail'],
        'protected_detail_tail': stock['protected_detail'],
        'interaction_and_provenance': stock['engagement'] + stock['secondary'],
        'recent_projections': stock['recent'],
        'census_observations': stock['census'],
        'operational_and_transition': stock['operations'] + stock['transitions'],
        'search_index_growth': stock['live_search'],
        'search_task_growth': stock['task_growth'],
        'baseline': stock['base'],
        'acquisition_avoidance': avoided_acquisition,
        'projection_avoidance': avoided_projection, 'archive_addon': archive,
        'ceiling_margin': durable_ceiling-total,
        'normal_durable_margin': durable_ceiling-postgres-engine,
        'pg_restore_stress': host_after_stress-max(0, postgres-35),
        'transition_stress': transition_ceiling-total-1.68-base.WEEK,
    }


def report(custom_days=None, custom_unlimited=False, **budget):
    writer = csv.writer(sys.stdout, lineterminator='\n')
    columns = estimate(0, base.c.M, 1, 'balanced').keys()
    writer.writerow(['mix', 'rate', 'profile', 'structural_hypothesis', 'avoidable_share',
                     'optional_projection_share', 'superseded_share', 'day',
                     *columns, 'annual_y9_to_y10', 'physical_plateau'])
    profiles = [profile for profile in PROFILES if profile != 'custom_unlimited' or custom_unlimited]
    if custom_days is not None:
        profiles.append('custom')
    for label, mix in base.MIXES.items():
        for rate in (110_679/base.c.RATE, 1, 1.5, 2):
            for profile in profiles:
                options = (0., .1) if profile in OPTIONAL_PROJECTION else (0.,)
                versions = (0., .5) if profile in UNLIMITED else (0.,)
                for structural in (False, True):
                    for avoidable in (0., .1):
                        for optional in options:
                            for superseded in versions:
                                def at(day):
                                    return estimate(day, mix, rate, profile, structural, avoidable,
                                                    optional, superseded, custom_days=custom_days, **budget)

                                late = at(3650)['total'] - at(3285)['total']
                                for day in (*base.DAYS, 3650):
                                    profile_label = f'custom_{custom_days}d' if profile == 'custom' else profile
                                    writer.writerow([label, round(rate, 6), profile_label, int(structural),
                                                     avoidable, optional, superseded, day,
                                                     *(round(v, 3) for v in at(day).values()),
                                                     round(late, 3), 'unproved'])


def first_ceiling_day(at, through=3650, *, margin='ceiling_margin'):
    """Return the first modeled breach, including a nonmonotone scenario."""
    return next((day for day in range(through + 1) if at(day)[margin] <= 0), None)


def plateau_report(custom_days=None, custom_unlimited=False, **budget):
    writer = csv.writer(sys.stdout, lineterminator='\n')
    writer.writerow(['mix', 'rate', 'profile', 'day_180_GB', 'year_1_GB', 'year_3_GB',
                     'year_3_live_durable_GB', 'year_3_recovery_stress_margin_GB',
                     'first_ceiling_day_with_recovery', 'first_normal_durable_ceiling_day', 'annual_y9_to_y10_GB',
                     'annual_state_GB', 'annual_historical_effects_GB', 'annual_residual_GB', 'physical_plateau'])
    profiles = ['compact', 'balanced', 'custom_180', 'archive']
    if custom_days is not None:
        profiles.append('custom')
    if custom_unlimited:
        profiles.append('custom_unlimited')
    for label, mix in base.MIXES.items():
        for rate in (110_679/base.c.RATE, 1, 1.5, 2):
            for profile in profiles:
                def at(day):
                    return estimate(day, mix, rate, profile, custom_days=custom_days, **budget)

                mature, earlier = at(3650), at(3285)
                growth = [round(mature[k]-earlier[k], 3)
                          for k in ('total', 'state', 'historical_effects', 'residual')]
                y3 = at(1095)
                ceiling = first_ceiling_day(at)
                durable_ceiling = first_ceiling_day(at, margin='normal_durable_margin')
                writer.writerow([label, round(rate, 6),
                                 f'custom_{custom_days}d' if profile == 'custom' else profile,
                                 round(at(180)['total'], 3), round(at(365)['total'], 3), round(y3['total'], 3),
                                 round(y3['live_durable'], 3), round(y3['pg_restore_stress'], 3),
                                 'beyond_10y' if ceiling is None else ceiling,
                                 'beyond_10y' if durable_ceiling is None else durable_ceiling,
                                 *growth, 'unproved'])


# These buckets partition modeled allocation. The initial steady stock is
# not reassigned to families without evidence from the original anchor.
GROWTH_FAMILIES = ('authoritative_winners', 'identity_state', 'current_edges', 'current_lists',
                   'ordinary_canonical_detail', 'creator_window_detail', 'protected_detail_tail',
                   'archive_addon', 'interaction_and_provenance', 'recent_projections',
                   'historical_effects', 'census_observations', 'operational_and_transition',
                   'search_index_growth', 'search_task_growth', 'recovery', 'residual', 'baseline')


def growth_report(custom_days=None, custom_unlimited=False, **budget):
    writer = csv.writer(sys.stdout, lineterminator='\n')
    writer.writerow(['mix', 'rate', 'profile', 'family', 'day_180_GB', 'year_3_GB',
                     'post_window_anchor_day', 'annual_after_anchor_GB', 'annual_y9_to_y10_GB'])
    profiles = ['compact', 'balanced', 'custom_180', 'archive']
    if custom_days is not None:
        profiles.append('custom')
    if custom_unlimited:
        profiles.append('custom_unlimited')
    start = max(180, custom_days or 0)
    for label, mix in base.MIXES.items():
        for rate in (110_679/base.c.RATE, 1, 1.5, 2):
            for profile in profiles:
                def at(day):
                    return estimate(day, mix, rate, profile, custom_days=custom_days, **budget)

                first = start if profile == 'custom' else 180
                mature, first_year, year3, year9, year10 = map(at, (first, first+365, 1095, 3285, 3650))
                day180 = mature if first == 180 else at(180)
                for family in (*GROWTH_FAMILIES, 'total'):
                    writer.writerow([label, round(rate, 6), f'custom_{custom_days}d' if profile == 'custom' else profile,
                                     family, round(day180[family], 3), round(year3[family], 3), first,
                                     round(first_year[family]-mature[family], 3),
                                     round(year10[family]-year9[family], 3)])


def checks():
    assert first_ceiling_day(lambda d: {'ceiling_margin': 10-d}, 20) == 10
    assert first_ceiling_day(lambda d: {'ceiling_margin': 10-d}, 9) is None
    assert first_ceiling_day(lambda d: {'ceiling_margin': -1 if d == 2 else 1}, 5) == 2
    for mix in base.MIXES.values():
        for day in (0, 30, 90, 120, 180, 1095, 3650):
            compact, balanced, archive, custom = (
                estimate(day, mix, 1, profile) for profile in
                ('compact', 'balanced', 'archive', 'custom_180')
            )
            assert compact['total'] <= balanced['total'] <= custom['total']
            for item in (compact, balanced, archive, custom):
                assert isclose(sum(item[k] for k in GROWTH_FAMILIES), item['total'])
                assert isclose(item['live_durable'] + item['recovery'], item['total'])
                assert isclose(item['normal_durable_margin']-item['ceiling_margin'], item['recovery'])
            assert isclose(archive['total'], balanced['total']+archive['archive_addon'])
            assert archive['engine'] == balanced['engine']
            unlimited = estimate(day, mix, 1, 'custom_unlimited', optional_projection=.1)
            assert unlimited['engine'] == balanced['engine']
            assert isclose(unlimited['archive_addon'], archive['archive_addon'])
            assert isclose(unlimited['total'] + unlimited['projection_avoidance'], archive['total'])
            assert (archive['archive_addon'] > 0) == (day > 90 and mix[3] > 0)
            assert archive['state'] == compact['state'] == custom['state']
            assert isclose(sum(balanced[k] for k in ('postgres', 'engine', 'recovery')),
                           balanced['total'])
            optional = estimate(day, mix, 1, 'custom_no_optional_discovery', optional_projection=.1)
            assert isclose(balanced['total']-optional['total'], optional['projection_avoidance'])
            assert optional['state'] == balanced['state'] and optional['engine'] == balanced['engine']
            defenses = estimate(day, mix, 1, 'balanced', avoidance=.1)
            assert isclose(defenses['total']+defenses['acquisition_avoidance'], balanced['total'])
            assert defenses['creator_window_detail'] == balanced['creator_window_detail']
            assert defenses['protected_detail_tail'] == balanced['protected_detail_tail']
            assert isclose(sum(rolling_stock(day, mix, 1, 90, structural=False).values()), balanced['total'])
            extended = estimate(day, mix, 1, 'custom', custom_days=365, durable_ceiling=500.)
            assert extended['total'] >= custom['total']
            assert isclose(extended['ceiling_margin']+extended['total'], 500.)


def positive_gb(raw):
    value = float(raw)
    if not isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError('budget must be finite and positive')
    return value


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    format_options = parser.add_mutually_exclusive_group()
    format_options.add_argument('--plateau', action='store_true', help='report first ceiling crossing and mature growth')
    format_options.add_argument('--growth-families', action='store_true', help='partition physical allocation and annual growth by ownership family')
    custom = parser.add_mutually_exclusive_group()
    custom.add_argument('--custom-days', type=int, help='add a finite comparison from 1 to 36525 days')
    custom.add_argument('--custom-unlimited', action='store_true',
                        help='compare unlimited canonical history with independent projection options')
    parser.add_argument('--durable-ceiling', type=positive_gb, default=base.c.LIMIT, help='decimal GB')
    parser.add_argument('--host-free', type=positive_gb, default=base.FREE, help='decimal GB at the model anchor')
    parser.add_argument('--physical-reserve', type=positive_gb, default=100., help='decimal GB')
    parser.add_argument('--transition-ceiling', type=positive_gb, default=55., help='decimal GB')
    args = parser.parse_args()
    if args.custom_days is not None and not 1 <= args.custom_days <= 36525:
        parser.error('custom day horizon must be from 1 to 36525')
    checks()
    selected = growth_report if args.growth_families else plateau_report if args.plateau else report
    del args.plateau, args.growth_families
    selected(**vars(args))
