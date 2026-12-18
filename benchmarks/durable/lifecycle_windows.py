"""Price refreshed content windows and independently test physical saturation."""
import csv
import sys
from math import isclose

import lifecycle as base

CREATOR_DAYS = 120
DEFAULT_CREATOR_SHARE = .15
DEFAULT_EXCEPTION_TAIL = .02
STATE = ('winners', 'identity', 'edges', 'lists')
DETAIL = ('notes', 'other')
AGING_POOLS = ('engagement', 'secondary', 'recent', 'transitions', 'operations', 'census')
OTHER_OPEN_POOLS = ('daily_and_receipts', 'hourly', 'residual', 'live_search', 'task_growth', 'recovery')


def rolling_stock(day, mix, rate, window, creator_share=DEFAULT_CREATOR_SHARE,
                  exception_tail=DEFAULT_EXCEPTION_TAIL,
                  structural=True, stabilization_day=None, state_day=None,
                  summary_snapshot_day=None, *, separate_detail_custody=False):
    """Apply funded rolling detail and explicit hypothetical high-water caps.

    Creator share and permanent tail are disjoint vintages. Pool caps assume
    proven reuse and the capacity to serve every ongoing obligation in that
    pool. State caps require a product policy if natural saturation fails.
    """
    if not 1 <= window <= 36525 or not 0 <= creator_share <= 1 or not 0 <= exception_tail <= 1:
        raise ValueError("invalid lifecycle inputs")

    def cohort(age):
        return base.policy(min(day, age), mix, rate, 'balanced', pins=1, structural=structural)

    stock = cohort(day)
    general = cohort(window)
    creator = cohort(max(window, CREATOR_DAYS))
    creator_detail, protected_detail = 0., 0.
    for k in DETAIL:
        scoped = creator_share * (creator[k] - general[k])
        protected = exception_tail * (stock[k] - creator[k])
        creator_detail += scoped
        protected_detail += protected
        stock[k] = general[k] if separate_detail_custody else general[k] + scoped + protected
    if separate_detail_custody:
        stock['creator_detail'] = creator_detail
        stock['protected_detail'] = protected_detail
    for stop, pools in ((stabilization_day, AGING_POOLS), (state_day, STATE),
                        (summary_snapshot_day, OTHER_OPEN_POOLS)):
        if stop is not None:
            bounded = cohort(stop)
            for k in pools:
                stock[k] = bounded[k]
    return stock


def variants():
    for name, mix in base.MIXES.items():
        for rate in (110_679/base.c.RATE, 1, 1.5, 2):
            for structural in (False, True):
                for horizon in (30, 90, 120):
                    for pin, tail in ((.05, 0), (.15, .02), (.30, .15)):
                        yield name, mix, rate, structural, horizon, pin, tail


def report():
    writer = csv.writer(sys.stdout, lineterminator='\n')
    writer.writerow(['mix', 'rate', 'structural_hypothesis', 'background_days', 'creator_share',
                     'post_120_exception_tail', 'day', 'total_GB', 'pg_GB', 'engine_GB',
                     'extra_recovery_GB', 'pg_restore_stress_margin_GB', 'ceiling_margin_GB',
                     'annual_y9_to_y10_GB', 'proof_of_plateau'])
    for name, mix, rate, structural, horizon, pin, tail in variants():
        def at(day):
            return rolling_stock(day, mix, rate, horizon, pin, tail, structural)
        late_growth = sum(at(3650).values()) - sum(at(3285).values())
        for day in (*base.DAYS, 3650):
            s = at(day)
            total = sum(s.values())
            engine = base.ENGINE + s['live_search'] + s['task_growth']
            pg = total - engine - s['recovery']
            restore = base.FREE - (total-base.START) - base.HOST - base.WEEK - max(0, pg-35)
            writer.writerow([name, rate, int(structural), horizon, pin, tail, day,
                             *(round(v, 3) for v in (total, pg, engine, s['recovery'], restore,
                                                    base.c.LIMIT-total, late_growth)), 'unproved'])


def frontier():
    for label, mix in base.MIXES.items():
        for window in (30, 90, 120):
            def at(day, **kwargs):
                return rolling_stock(day, mix, 1, window, **kwargs)

            y3, y10 = (sum(at(day).values()) for day in (1095, 3650))
            aging = sum(at(1095, stabilization_day=120).values())
            only_state_open = at(3650, exception_tail=0, stabilization_day=120, summary_snapshot_day=120)
            fixed = sum(only_state_open.values()) - sum(only_state_open[k] for k in STATE)
            plateau = at(3650, exception_tail=0, stabilization_day=120, summary_snapshot_day=120, state_day=120)
            state_limit = base.c.LIMIT - fixed
            state_margin = state_limit - sum(plateau[k] for k in STATE)
            # If everything else truly plateaus, price headroom left for all
            # current state combined. That room is finite, not an annual budget.
            current = at(3650)
            previous = at(3285)
            changes = [sum(current[k]-previous[k] for k in group)
                       for group in (STATE, DETAIL, AGING_POOLS, OTHER_OPEN_POOLS)]
            print(label, window, 'Y3 / Y10 / Y3 with aging pools flat / illustrative plateau /'
                  ' state stock ceiling / state margin at day120 / annual by pool',
                  *(round(v, 3) for v in (y3, y10, aging, sum(plateau.values()),
                                          state_limit, state_margin, *changes)))
            assert isclose(sum(changes), y10-sum(previous.values()), abs_tol=1e-8)
            assert isclose(sum(plateau.values()), sum(at(3660, exception_tail=0, stabilization_day=120,
                                              summary_snapshot_day=120, state_day=120).values()))


if __name__ == '__main__':
    if sys.argv[1:] == ['--frontier']:
        frontier()
    elif not sys.argv[1:]:
        report()
    else:
        sys.exit('usage: lifecycle_windows.py [--frontier]')
