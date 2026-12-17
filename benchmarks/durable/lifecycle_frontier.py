"""Stress the two independent assumptions behind reducing broad detail."""
from lifecycle import CONTENT, MIXES, STATE, policy, metrics
from capacity import LIMIT, RATE


def run():
    for label, mix in MIXES.items():
        def balanced(day, **kw):
            return policy(day, mix, 1, 'balanced', **kw)

        before = balanced(30)
        after = balanced(1095)
        year3 = sum(after.values())
        state = sum(after[k]-before[k] for k in STATE)
        minimum = year3-state
        # Diagnostic only. Neither residual nor operational reuse is proved.
        peak = balanced(120)
        candidates = ('residual', 'operations', 'secondary', 'transitions', 'recent', 'census')
        absorb = sum(after[k]-peak[k] for k in candidates)
        print(label, 'GB y3 / state growth after day30 / rest / fraction affordable',
              *(round(v, 3) for v in (year3, state, minimum, (LIMIT-minimum)/state)))
        print('  if 100% non-state candidate reuse after 120d, GB and state fraction',
              round(absorb, 2), round((LIMIT-minimum+absorb)/state, 3))
        print('  y3 with no old detail, all old detail, 15% plus extra 128B/ID since day120',
              *(round(x, 2) for x in (sum(balanced(1095, pins=0).values()),
                                      sum(balanced(1095, pins=1).values()),
                                      year3+128*RATE*975/1e9)))
        print('  annual change Y2 to Y3 at balanced, and annual differences by family')
        def slope(name, **kwargs):
            a, b = [policy(d, mix, 1, name, **kwargs) for d in (730, 1095)]
            return {k:b[k]-a[k] for k in a}
        broad, same, priced = slope('broad'), slope('balanced', pins=1), slope('balanced')
        print('  structural before policy', {k:round(broad[k]-same.get(k, 0), 3)
                                             for k in broad if broad[k]!=same.get(k)})
        print('  detail after structure', {k:round(same[k]-priced[k], 3) for k in CONTENT})
        print('  annual state growth, implicit reuse and residual',
              round(sum(priced[k] for k in STATE), 3), round(priced['residual'], 3))
        for rate in (1, 1.5, 2):
            # A local recovery requirement is conditional, independent of the
            # temporary operating lease. Find its last solvent whole day.
            def restore_margin(t):
                return metrics(t, mix, rate, 'balanced')['pg_restore_stress']
            lo, hi = 0, 1095
            assert restore_margin(lo) > 0 > restore_margin(hi)
            while lo+1 < hi:
                mid = (lo+hi)//2
                if restore_margin(mid) < 0:
                    hi = mid
                else:
                    lo = mid
            at = metrics(lo, mix, rate, 'balanced')
            print('  balanced last local restore day / PG / total / day 120 restore margin at',
                  rate, lo, *(round(x, 2) for x in (at['pg'], at['total'], restore_margin(120))))
        for name in ('broad', 'defense', 'balanced', 'minimal'):
            lo, hi = 0, 3650
            while lo+1 < hi:
                mid = (lo+hi)//2
                if metrics(mid, mix, 1, name)['total'] > LIMIT:
                    hi = mid
                else:
                    lo = mid
            low, high = 0., 2.
            for _ in range(32):
                mid = (low+high)/2
                if metrics(1095, mix, mid, name)['total'] > LIMIT:
                    high = mid
                else:
                    low = mid
            print('  first normal breach day / Y3 affordable fraction of 1x', name, hi, round(low, 3))


if __name__ == '__main__':
    run()
