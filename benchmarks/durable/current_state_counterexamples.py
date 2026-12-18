"""Small counterexamples to universal coverage and safe stateless replay.

Abstract already-verified versions, no crypto or production code. The rank
illustration uses pure seed teleport and dangling redistribution to that seed.
"""
from itertools import product
from math import isclose


def order(version):
    timestamp, event_id = version
    return timestamp, -event_id


def check_replay():
    # A globally published floor permits forgetting individual order records
    # only when ALL retired and still-replayable winners are at/below it.
    versions = list(product(range(4), range(3)))
    accepted = 0
    for former, candidate, floor in product(versions, versions, range(4)):
        if former[0] <= floor < candidate[0]:
            assert order(candidate) > order(former)
            accepted += 1
    # Same relay answer, three different valid histories. An exact-ID delete
    # can be for an unseen or future-timestamped event. A floor alone fails.
    relay = (2, 1)
    histories = [([], set()), ([(2, 0)], set()), ([], {relay})]
    truth = [relay not in deletes and max(heads+[relay], key=order) == relay
             for heads, deletes in histories]
    assert truth == [True, False, False] and relay[0] > 1
    print('strict advances', accepted, 'stateless truth conflict', truth)


def rank(edges):
    p = {'root': 1.}
    for _ in range(120):
        out = {'root': .15}
        for source, value in p.items():
            targets = edges.get(source, ('root',))
            for key in targets:
                out[key] = out.get(key, 0.)+.85*value/len(targets)
        p = out
    assert isclose(sum(p.values()), 1)
    return p


def check_graph():
    # Same active relationship root -> cold. Dropping outgoing rows for
    # cold affects both other destinations and PageRank at root.
    full = {'root': ('cold', 'active'), 'active': ('root',), 'cold': ('active',)}
    reduced = {k: v for k, v in full.items() if k != 'cold'}
    before, after = rank(full), rank(reduced)
    assert 'cold' in reduced['root']
    assert after['root'] > before['root'] and after['active'] < before['active']
    print('rank', {k: (round(before[k], 4), round(after[k], 4)) for k in before})
    # Same source survival, dramatically different retained edge coverage.
    degrees = [40]*95+[1240]*5
    print('95% sources retained, edge fractions',
          sum(degrees[:95])/sum(degrees), sum(degrees[5:])/sum(degrees))


if __name__ == '__main__':
    check_replay()
    check_graph()
