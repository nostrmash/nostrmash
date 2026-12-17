"""Policy layer for capacity.stock. Decimal GB, deterministic, no network."""
import csv
import sys
from math import isclose

import capacity as c

PG, ENGINE, FREE = 2.395846335, 7.704989696, 539.502333952
START = PG + ENGINE
# Reserve, WAL/temp, deployment/restore, bursts, other host, outstanding.
HOST = 100 + 15 + 35 + 15 + 5 + 1.68
WEEK = 40.74
MIXES = dict(sample=c.M, content=c.H, metadata=[.43, .40, .14, .01, .01, .01])
DAYS = (30, 90, 180, 365, 730, 1095, 1825)
POLICIES = ('broad', 'defense', 'balanced', 'minimal')
CONTENT = ('notes', 'other')
STATE = ('winners', 'identity', 'edges', 'lists')


def policy(days, mix, rate, name, abuse=0., pins=.15, structural=True):
    """Incremental vintages, same initial stock for all policies.

    Abuse = fraction of note/other source cost removable AFTER day 35.
    Only charge it against detail still retained under the selected horizon.
    No extrapolation to graph, identity, claims outside source, or search.
    """
    assert name in POLICIES and 0 <= abuse <= 1 and 0 <= pins <= 1
    assert days >= 0 and rate > 0 and isclose(sum(mix), 1)
    scoped = name in ('balanced', 'minimal')
    narrow = name == 'minimal'
    case = 'design' if scoped and structural else 'refit'

    def vintage(t):
        result = c.stock(min(days, t), mix, rate, case)
        result['base'] = START
        # Use combined proof-bearing fixture screen vs original hypothetical 30%.
        if case == 'design':
            result['edges'] *= .775 / .70
        return result

    data = vintage(days)
    # Sensitivity to marginal population admitted after day 30. Keep mixed
    # residual, clocks, operational reserves and engine at broad prices.
    if narrow:
        initial = vintage(30)
        for k in STATE:
            data[k] = initial[k] + .20 * (data[k] - initial[k])

    if scoped:
        # Keep the protected tail at full marginal price, with no free
        # aggregate-only conversion or retirement of independent evidence.
        for k in CONTENT:
            retained = vintage(120)[k]
            if narrow:
                retained = vintage(35)[k] + .10 * (retained - vintage(35)[k])
            data[k] = retained + (.02 if narrow else pins) * (data[k] - vintage(120)[k])
    if name != 'broad':
        for k in CONTENT:
            start = vintage(35)[k]
            data[k] -= abuse * (data[k] - start)
    assert min(data.values()) >= 0
    return data


def metrics(day, mix, rate, name, abuse=0., **kw):
    d = policy(day, mix, rate, name, abuse, **kw)
    total = sum(d.values())
    live = ENGINE + d['live_search'] + d['task_growth']
    pg = total - live - d['recovery']
    # Price isolated full PG restore beyond reserved 35, alternatively S or
    # H/G/P. Do not spend one allowance on two simultaneous operations.
    normal = FREE - (total - START) - HOST
    restore = normal - max(0, pg - 35)
    stress = normal - WEEK
    # Transition stress includes the planned recovery generation. No
    # assumption that today's temporary authority is renewed at this cut.
    transition = 55 - total - 1.68 - WEEK
    # Day-zero prices, carried as a separate simultaneous-copy floor.
    # Price legacy edge growth alongside binary plus 0.35 GB for current copy.
    # H open keys: already included in design, reserve one extra on restore.
    # P one extra generation while paired. S staging priced separately.
    shadow = 0.
    if name in ('balanced', 'minimal'):
        shadow = (.35 + d['edges']/(.775 if kw.get('structural', True) else 1)
                  + (c.RATE+50_000)*320*min(day, 36)*rate/1e9
                  + 900*c.RATE*mix[3]*min(day, 121)*rate/1e9)
    return dict(pg=pg, engine=live, recovery=d['recovery'], total=total,
                margin=c.LIMIT-total, host_margin=normal,
                host_stress=stress, pg_restore_stress=restore-WEEK,
                transition_stress=transition, hgp_shadow_stress_cost=shadow,
                shadow_transition_margin=transition-shadow,
                search_rehearsal_margin=transition-max(26, 5*d['recovery'])+d['recovery'])


def variants():
    for label, mix in MIXES.items():
        for rate in (110_679/c.RATE, 1, 1.5, 2):
            for name in POLICIES:
                for abuse in (0., .02, .10):
                    yield label, mix, rate, name, abuse


def report():
    writer = csv.writer(sys.stdout, lineterminator='\n')
    writer.writerow(['mix', 'rate', 'policy', 'avoidable_share', 'day',
                     *metrics(0, c.M, 1, 'broad'), 'tail_GB_per_year'])
    for label, mix, rate, name, abuse in variants():
        def at(day):
            return metrics(day, mix, rate, name, abuse)
        slope = at(1825)['total'] - at(1460)['total']
        for day in DAYS:
            writer.writerow([label, rate, name, abuse, day,
                             *(round(v, 3) for v in at(day).values()), round(slope, 3)])


def checks():
    for _, mix, rate, name, abuse in variants():
        prev = 0
        for day in (0, 14, 30, 35, 36, 90, 120, 121, 180, 365, 730, 1095, 1825):
            out = metrics(day, mix, rate, name, abuse)
            total = out['total']
            control = c.total(day, mix, rate, 'refit') + START - c.BASE
            keys = policy(day, mix, rate, name, abuse).get('sealed_keys', 0)
            assert prev <= total + 1e-8 and total <= control + 1e-8 + keys
            assert isclose(total, out['pg'] + out['engine'] + out['recovery'])
            if name == 'broad' or (name == 'defense' and abuse == 0):
                assert isclose(total, control)
            if name in ('balanced', 'minimal'):
                # Structural delta and policy delta evaluated sequentially.
                no_layout = metrics(day, mix, rate, name, abuse, structural=False)['total']
                assert no_layout <= control + 1e-8
                before = metrics(day, mix, rate, name, 0.)['total']
                assert before >= total - 1e-8
                assert before - total <= control - metrics(day, mix, rate, 'defense', abuse)['total'] + 1e-8
            prev = total
    assert isclose(55 - START - 1.68 - WEEK, 2.479163969)


if __name__ == '__main__':
    checks()
    report()
