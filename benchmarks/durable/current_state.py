"""Current-state cohort sensitivities on lifecycle_profiles, decimal GB.

No I/O except stdout. Run with -B. See docs/design/current-state/economics.md.
"""
import argparse
import csv
from dataclasses import dataclass, replace
from functools import lru_cache
from math import isclose, isfinite
import sys

import lifecycle_profiles as profiles
from lifecycle_windows import rolling_stock, STATE

base = profiles.base
DAYS = (30, 90, 180, 365, 730, 1095)
RATES = (110679 / base.c.RATE, 1., 1.5, 2.)
OPERATING_CEILINGS = (330, 380, 400, 420, 450)
ORDINARY_DURABLE_COMMITMENT = 1.68
# Counterfactuals, never measured shares. 95% x 40 + 5% x 1240 = 100.
DEGREE = ((.95, 40, .12), (.05, 1240, .35))


@dataclass(frozen=True)
class Policy:
    history: str = 'balanced'
    profile: int = 0  # 0 denotes no retirement in this simulation only
    graph: int = 0
    tier: bool = False
    versions: bool = False
    keep_proof: bool = False
    binary: bool = False
    graph_admit: float = 1.
    budget: float = 0.   # incremental optional physical GB
    closed: bool = False  # break-even experiment only
    stable_required: bool = False


@dataclass(frozen=True)
class Stress:
    protected: float = .05
    repeat: float = .35
    degree: float = 1.
    discovery: float = 1.
    heap_reuse: float = .85
    index_reuse: float = .85
    drain: float = 1.  # fraction of eligible bytes actually processed
    lookups: int = 1000
    versions: float = .20
    active: float = .15


SCOPED = Policy(profile=365, graph=180, tier=True, versions=True, graph_admit=.60)
BUDGET = replace(SCOPED, budget=60)
COMBINED = replace(BUDGET, binary=True)
CASES = {
    'legacy': Policy('legacy'), 'broad': Policy(), 'ordinary30': Policy('compact'),
    'ordinary180': Policy('custom_180'),
    'archive': Policy('archive'), 'binary': Policy(binary=True), 'versions': Policy(versions=True),
    **{'both'+str(h): Policy(profile=h, graph=h) for h in (30, 90, 180, 365, 730)},
    'profile365': Policy(profile=365), 'source180': Policy(graph=180),
    'split': Policy(profile=365, graph=180), 'tier': Policy(profile=365, graph=180, tier=True),
    'proof': Policy(profile=365, graph=180, tier=True, keep_proof=True),
    'scoped': SCOPED, 'budget': BUDGET, 'combined': COMBINED,
    'compact_trial': replace(COMBINED, history='compact', profile=180, graph=180),
    'compact_graph90_sensitivity': replace(COMBINED, history='compact', profile=180, graph=90),
    'balanced_trial': replace(COMBINED, graph=365),
    'frontier': replace(COMBINED, closed=True),
    'flat_test': replace(COMBINED, closed=True, stable_required=True),
}
STRESSES = {
    'central': Stress(), 'churn': Stress(discovery=1.5),
    'hubs': Stress(degree=2), 'weak': Stress(heap_reuse=.25, index_reuse=.25),
    'strong': Stress(heap_reuse=1, index_reuse=1), 'protected': Stress(protected=.25),
    'index_drag': Stress(heap_reuse=1, index_reuse=.25),
    'returns': Stress(repeat=.85, lookups=10000), 'slow': Stress(drain=.50),
    'few_versions': Stress(versions=.05), 'many_versions': Stress(versions=.40),
    'persistent': Stress(active=.70), 'attack': Stress(discovery=2, degree=2,
        repeat=.85, lookups=10000, active=.70, drain=.5, heap_reuse=.25, index_reuse=.25, protected=.25),
}


@lru_cache(maxsize=256)
def original(day, label, rate, history):
    mix = base.MIXES[label]
    if history == 'legacy':
        return base.policy(day, mix, rate, 'broad')
    stock = rolling_stock(day, mix, rate, profiles.PROFILES[history], structural=False)
    if history == 'archive':
        stock['archive_addon'] = profiles.estimate(day, mix, rate, history)['archive_addon']
    return stock


def occupancy(t, horizon, persistent, repeat):
    """Integrate one arrival/day. Initial activity and up to 3 renewals 240d apart.

    Each renewal resets age. A return before expiry does not insert a second
    copy. One persistent arrival stream never ages. Return flow is per day.
    """
    full, dormant, reinstalls = t*persistent, 0., 0.
    for i in range(4):
        age = max(t - 240*i, 0)
        weight = (1-persistent)*repeat**i
        length = min(age, horizon or age)
        hot = min(length, 90)
        if i and 0 < horizon < 240:
            reinstalls += weight*int(age > 0)
        # Exclude age intervals already counted by the next renewal.
        overlap = max(0, length-240)*repeat if i < 3 else 0
        full += weight*hot
        dormant += weight*(length-hot-overlap)
    return full, dormant, reinstalls


def measure(day, label, rate, policy, stress):
    """Partition post-30 state only. The first 30 days stay fully priced."""
    p, s = policy, stress
    mix = base.MIXES[label]
    t = max(0, day-30)
    raw = original(day, label, rate, p.history)
    opening = original(min(day, 30), label, rate, p.history)
    nonstate = {k: v for k, v in raw.items() if k not in STATE}
    if p.closed:
        # A required stock target, not a feature or a migration saving.
        nonstate = {k: v for k, v in original(min(day, 120), label, rate, p.history).items()
                    if k not in STATE}
    # All four inherited pools have linear tails beyond day 30.
    daily = {k: (raw[k]-opening[k])*s.discovery/max(t, 1) for k in STATE}
    # Degree sensitivity is on edge and normalized-list bytes. Extra signed
    # tag size is unpriced, hence high-degree demand is a lower screen.
    weights = [x*y for x, y in zip(mix[:3], base.c.WEIGHTS)]
    replaceable_weight = sum(weights)
    share3 = weights[2]/replaceable_weight if replaceable_weight else 0.
    winner = daily['winners']*(1-s.versions)
    # Destination-only auxiliary state, not another copy of edge endpoints.
    identity = daily['identity']
    # family, offered GB/day, graph owner, degree weighted, dormant fraction
    families = [
        ('profile_relay_heads', winner*(1-share3), False, False, 1.),
        ('signed_contacts', winner*share3, True, True, 1.),
        ('superseded', daily['winners']*s.versions, False, False, 1.),
        ('author', .85*identity, False, False, .35),
        ('destination', .15*identity, True, False, .35),
        ('edges', daily['edges']*s.degree, True, True, 0.),
        ('lists', daily['lists']*s.degree, True, True, .15)]
    # Illustrative owner-equivalents, not a production distinct count.
    new_authors = .85*identity*1e9/4500
    new_sources = daily['edges']*1e9/1600/100
    lifecycle = bool(p.profile or p.graph)
    families.append(('activity', new_authors*256/1e9 if lifecycle else 0., False, False, 1.))
    fixed, optional = {}, {}
    hot = cold = pins = backlog = heap_gap = index_gap = 0.
    required_days = min(t, 1065) if p.stable_required else t
    active_n = dormant_n = protected_n = reentries = 0.
    for key, flow, graph, weighted, cold_price in families:
        head = key in ('profile_relay_heads', 'signed_contacts')
        versions = key == 'superseded'
        horizon = p.graph if graph else p.profile
        if versions or (head and p.keep_proof):
            horizon = 0
        admit = p.graph_admit if graph else 1.
        # G affects only incremental edges and includes its proof dictionary.
        unit = flow*(.775 if key == 'edges' and p.binary else 1)
        fixed[key] = unit*s.protected*required_days
        pins += fixed[key]
        optional[key] = 0.
        for probability, degree, survival in DEGREE if weighted else [(1., 100, .15)]:
            weight = probability*degree/100
            live, dormant, returns = occupancy(t, horizon, min(1., survival+s.active-.15), s.repeat)
            factor = unit*(1-s.protected)*admit*weight
            if versions and p.versions:
                live = dormant = 0.
            price = cold_price if p.tier and horizon else 1.
            full = factor*live
            reduced = factor*dormant*price
            # At equal inflow, integrate expiry debt and failed reuse. Charge
            # each new residency after an actual gap, never each relay hit.
            restarts = 0.
            if horizon:
                restarts = sum(max(0, t-i*240)*s.repeat**i for i in range(1, 4))
                restarts *= (1-min(1., survival+s.active-.15))*(1 if horizon < 240 else 1-price)
            freed = max(0., factor*(t+restarts)-full-reduced)
            debt = freed*(1-s.drain)
            # Proxy split for reusable bytes, not a row-size measurement.
            idx = .80 if key == 'edges' else .50
            heap = freed*s.drain*(1-idx)*(1-s.heap_reuse)
            index = freed*s.drain*idx*(1-s.index_reuse)
            hot += full
            cold += reduced
            backlog += debt
            heap_gap += heap
            index_gap += index
            optional[key] += full+reduced+debt+heap+index
            if key == 'author':
                protected_n = new_authors*required_days*s.protected
                active_n = new_authors*(1-s.protected)*live
                dormant_n = new_authors*(1-s.protected)*dormant
                reentries += new_authors*(1-s.protected)*returns
            if key == 'edges':
                reentries += new_sources*(1-s.protected)*admit*probability*returns
    # Cap physical demand, not logical expiry. No refund for rejected work
    # already done outside state. This is a feasibility bound, not a queue.
    demand = sum(optional.values())
    allowed = min(demand, p.budget) if p.budget else demand
    scale = allowed/demand if demand else 1.
    state = {k: fixed[k]+scale*v for k, v in optional.items()}
    opening_gb = sum(opening[k] for k in STATE)
    stranded = heap_gap+index_gap
    total_state = opening_gb+sum(state.values())
    assert isclose(total_state, opening_gb+pins+scale*(hot+cold+backlog+stranded))
    # One day of incremental successful lookup cache. Traffic is offered,
    # before dispatch/policy limits. No savings credited to the search engine.
    requests = (s.lookups*rate + reentries) if lifecycle and t else 0.
    cache = requests*8192/1e9
    total = sum(nonstate.values())+total_state+cache
    engine = base.ENGINE+nonstate['live_search']+nonstate['task_growth']
    pg = total-engine-nonstate['recovery']
    host = base.FREE-(total-base.START)-base.HOST-base.WEEK
    return dict(total=total, pg=pg, engine=engine, live_durable=pg+engine, state=total_state, opening=opening_gb,
                active_GB=hot*scale, dormant_GB=cold*scale, protected_GB=pins,
                debt=backlog*scale, unreused=stranded*scale, heap_gap=heap_gap*scale, index_gap=index_gap*scale,
                unmet=demand-allowed,
                active_equiv=active_n*scale, dormant_equiv=dormant_n*scale, protected_equiv=protected_n,
                new_authors_day=new_authors, new_sources_day=new_sources, returns_day=reentries,
                requests_day=requests, cache=cache, host_stress=host, restore=host-max(0, pg-35),
                bootstrap_transition=55-total-1.68-base.WEEK, **state, **nonstate)


def crossing(at, field, limit):
    # These are monotone gross stocks with no credit for returning blocks.
    lo, hi = 0, 3650
    if at(hi)[field] < limit:
        return '>3650'
    while lo < hi:
        mid = (lo+hi)//2
        if at(mid)[field] >= limit:
            hi = mid
        else:
            lo = mid+1
    return lo


def scenario(label, rate, name, stress, durable_ceiling=base.c.LIMIT):
    @lru_cache(maxsize=None)
    def at(day):
        return measure(day, label, rate, CASES[name], STRESSES[stress])

    row = dict(mix=label, rate=rate, case=name, stress=stress)
    row.update({'d'+str(d): at(d)['total'] for d in DAYS})
    row['ceiling_day'] = crossing(at, 'total', durable_ceiling)
    row['live_ceiling_day'] = crossing(at, 'live_durable', durable_ceiling)
    row['funded_live_ceiling_day'] = crossing(at, 'live_durable', durable_ceiling-ORDINARY_DURABLE_COMMITMENT)
    row['restore_failure_day'] = crossing(lambda d: {'gap': -at(d)['restore']}, 'gap', 0)
    for field in ('total', 'live_durable', 'state', 'protected_GB', 'unmet', 'task_growth', 'recovery'):
        row['late_'+field] = at(3650)[field]-at(3285)[field]
    row['late_nonstate_without_recovery'] = row['late_live_durable']-row['late_state']
    for k in ('state', 'live_durable', 'host_stress', 'restore', 'bootstrap_transition', 'unmet', 'debt', 'unreused', 'requests_day'):
        row['y3_'+k] = at(1095)[k]
    row['plateau'] = 'unproved'
    return row


def operating_frontier(free, postgres_durable, search_durable):
    """Price mature work against one filesystem cut, in decimal GB.

    Free space already reflects today's allocated WAL, OS, logs and images.
    Put back only stock governed by the durable ceiling, then spend the
    whole candidate envelope once, including its ordinary commitment.
    """
    usable = free + postgres_durable + search_durable
    recovery_pg_share = 403.07 / (403.07 + 34.97)  # Original audit, a stress shape.
    reserve = 100 + 5  # Physical operating reserve and existing host commitments.
    # One maintenance operation at a time. This screens a full output copy,
    # new WAL, control/scratch and one adverse day's intake from the old week.
    work_overhead = 8 + 5 + 26.37 / 7
    for ceiling in OPERATING_CEILINGS:
        headroom = usable - reserve - ceiling
        yield dict(durable_ceiling=ceiling, physical_work_headroom=headroom,
                   audited_index_replacement_margin=headroom - (1.10 * 27.24 + work_overhead),
                   audited_graph_rewrite_margin=headroom - (1.10 * 55.83 + work_overhead),
                   concurrent_pg_restore_lower_bound=ceiling * recovery_pg_share,
                   concurrent_pg_restore_margin=headroom - ceiling * recovery_pg_share)


def checks():
    profiles.checks()
    for mix in base.MIXES:
        for rate in RATES:
            for name in ('broad', 'ordinary30', 'ordinary180', 'archive'):
                p = CASES[name]
                for d in (0, 29, *DAYS, 3650):
                    ref = profiles.estimate(d, base.MIXES[mix], rate, p.history)
                    trial = measure(d, mix, rate, p, Stress())
                    for key in ('state', 'total', 'engine'):
                        assert isclose(ref[key], trial[key])
                    assert isclose(ref['pg_restore_stress'], trial['restore'])
    assert scenario('sample', 1., 'broad', 'central')['ceiling_day'] == 659
    for day in (30, 90, 365, 1095):
        legacy = measure(day, 'sample', 1., CASES['legacy'], Stress())
        expected = base.metrics(day, base.MIXES['sample'], 1., 'broad')
        assert isclose(legacy['live_durable'], expected['pg'] + expected['engine'])
        assert isclose(legacy['total'], expected['total'])
    assert scenario('sample', 1., 'broad', 'central', 400)['funded_live_ceiling_day'] > scenario(
        'sample', 1., 'broad', 'central')['funded_live_ceiling_day']
    rows = list(operating_frontier(555, 4, 8))
    assert rows[0]['physical_work_headroom'] == 132
    assert rows[2]['audited_index_replacement_margin'] > 0
    assert all(r['concurrent_pg_restore_margin'] < 0 for r in rows)
    for t in (30, 240, 241, 400, 900, 3650):
        assert isclose(sum(occupancy(t, 0, .15, .35)[:2]), t)
    for name, p in CASES.items():
        prev = 0
        for d in (0, 30, 31, 90, 120, 180, 269, 270, 271, 365, 730, 1095, 3285, 3650):
            row = measure(d, 'sample', 1., p, Stress())
            assert row['total'] >= prev-1e-8
            prev = row['total']
            assert isclose(row['live_durable']+row['recovery'], row['total'])
            if p.budget:
                assert row['state']-row['opening']-row['protected_GB'] <= p.budget+1e-8
    for name in ('both180', 'split', 'tier', 'proof'):
        def trial(stress):
            return measure(1095, 'sample', 1., CASES[name], stress)['total']
        assert trial(Stress(heap_reuse=1, index_reuse=1)) <= trial(Stress()) <= trial(Stress(heap_reuse=.25, index_reuse=.25))
        assert trial(Stress()) <= trial(Stress(drain=.5))
    assert scenario('sample', 1., 'frontier', 'central')['late_total'] > 0
    assert abs(scenario('sample', 1., 'flat_test', 'central')['late_total']) < 1e-8


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--all', action='store_true', help='cross every case with every workload and stress')
    parser.add_argument('--mix', choices=base.MIXES, default='sample')
    parser.add_argument('--case', choices=CASES)
    parser.add_argument('--stress', choices=STRESSES, default='central')
    parser.add_argument('--durable-ceiling', type=int, choices=OPERATING_CEILINGS, default=base.c.LIMIT)
    parser.add_argument('--physical-cut', type=float, nargs=3, metavar=('FREE', 'POSTGRES', 'SEARCH'),
                        help='compare all ceiling candidates using one physical cut in decimal GB')
    parser.add_argument('--observed-kind-counts', type=float, nargs=6,
                        metavar=('PROFILE', 'RELAY_LIST', 'CONTACTS', 'NOTE', 'ENGAGEMENT', 'OTHER'),
                        help='use the measured mix of useful inserts in the named groups')
    throughput = parser.add_mutually_exclusive_group()
    throughput.add_argument('--rate', type=float, choices=RATES, default=1.)
    throughput.add_argument('--observed-valid-per-second', type=float,
                            help='substitute a matched useful-intake measurement for the fixture rate')
    parser.add_argument('--detail', type=int, help='stock partition at model day, one case or all')
    args = parser.parse_args()
    if args.detail is not None and args.detail < 0:
        parser.error('day must be nonnegative')
    if args.observed_valid_per_second is not None:
        if not isfinite(args.observed_valid_per_second) or args.observed_valid_per_second <= 0:
            parser.error('observed useful throughput must be positive and finite')
        rates = (args.observed_valid_per_second*86400/base.c.RATE,)
    else:
        rates = RATES if args.all else (args.rate,)
    checks()
    writer = csv.writer(sys.stdout, lineterminator='\n')
    if args.physical_cut is not None:
        if not all(isfinite(value) and value >= 0 for value in args.physical_cut):
            parser.error('physical-cut allocations must be nonnegative and finite')
        for i, row in enumerate(operating_frontier(*args.physical_cut)):
            if i == 0:
                writer.writerow(row)
            writer.writerow(round(value, 3) for value in row.values())
        return
    if args.observed_kind_counts is not None:
        counts = args.observed_kind_counts
        total = sum(counts)
        if not isfinite(total) or total <= 0 or not all(isfinite(value) and value >= 0 for value in counts):
            parser.error('observed counts must be nonnegative and finite with a positive finite sum')
        base.MIXES['observed'] = [value / total for value in counts]
        args.mix = 'observed'
    first = True
    for mix in (base.MIXES if args.all else [args.mix]):
        for rate in rates:
            for name in ([args.case] if args.case else CASES):
                for stress in (STRESSES if args.all else [args.stress]):
                    row = scenario(mix, rate, name, stress, args.durable_ceiling) if args.detail is None else dict(
                        mix=mix, rate=rate, case=name, stress=stress, day=args.detail,
                        **measure(args.detail, mix, rate, CASES[name], STRESSES[stress]))
                    if args.observed_valid_per_second is not None:
                        row['observed_valid_per_second'] = args.observed_valid_per_second
                    if args.durable_ceiling != base.c.LIMIT:
                        row['modeled_durable_ceiling'] = args.durable_ceiling
                    if first:
                        writer.writerow(row)
                        first = False
                    writer.writerow(round(v, 5) if isinstance(v, float) else v for v in row.values())


if __name__ == '__main__':
    main()
