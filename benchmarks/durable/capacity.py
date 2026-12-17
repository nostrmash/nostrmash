"""Decimal GB sensitivities for the durable-design decision, no live inputs."""
from math import isclose

BASE = 2.263168703 + 7.692738560
LIMIT = 330
RATE = 112_320
M = [x/4980 for x in (1794,2080,501,296,139,170)]
H = [.18,.12,.10,.30,.28,.02]
# Reproduce the original relative kind weights. Price canonical, auxiliary
# fields, first relay, primary search, feed and claims once per cohort.
RAW = (3.2,2.6,13.4,3.8,3.1,4)
CLAIMS = (8386/1794,9724/2080,2477/501,2215/296,933/139,804/170)
TAGS = (169/1794,0,6/501,1473/296,439/139,4235/170)
OTHER = (.15,.10,.15,3.6,1.3,1.2)
WEIGHTS = [raw+.30*claims+.38*tags+other+1.35
           for raw,claims,tags,other in zip(RAW,CLAIMS,TAGS,OTHER)]
SCALE = .83764/sum(share*weight for share,weight in zip(M,WEIGHTS))
assert isclose(sum(M),1) and isclose(sum(H),1)


def stock(days, mix, rate, scenario="refit"):
    """Use a common envelope for retained population and imperfect reuse."""
    design = scenario in ("design","saturation")
    saturation = scenario == "saturation"
    identity = .5+.5*mix[0]/M[0]
    content = (mix[3]+mix[4])/(M[3]+M[4])
    history = .65+.35*content
    notes = mix[3]/M[3]

    def life(horizon, tail):
        return min(days,horizon) + tail*max(0,days-horizon)

    winners = min(days,2)+.4*max(0,min(days,30)-2)
    winners += (.06 if saturation else .16)*max(0,days-30)
    exposure = [winners]*3+[life(14,.85),life(32,.1),life(35,.6)]
    source = [SCALE*f*w*d for f,w,d in zip(mix,WEIGHTS,exposure)]
    graph_life = life(30,.08 if saturation else .27)
    identity_life = life(30,.12 if saturation else .35)
    edge_daily = .29079 if scenario == "old" else .24038
    # Lower expected net benefit than the 36% isolated graph result.
    edge_price = .70 if design else 1
    hourly = life(120,.40) if design else days
    groups = dict(
        winners=sum(source[:3]), notes=source[3], engagement=source[4], other=source[5],
        secondary=.05828*life(30,.10), recent=.072*life(90,.10),
        edges=edge_daily*graph_life*edge_price, lists=.01374*graph_life,
        identity=.19022*identity*identity_life, transitions=.08387*life(35,.10),
        operations=.03079*life(2,.10), census=.035*life(35,.10),
        daily_and_receipts=.02056*history*days, hourly=.017*history*hourly,
        residual=.11657*(.75+.25*content)*life(90,.40))
    if scenario == "old":
        groups["engine"] = .1554*(.45*identity+.30*notes+.25)*life(30,.45)
        return dict(base=9.581237951, **{k:v*rate for k,v in groups.items()})

    # All current bytes remain. Give success-history maintenance zero savings
    # versus the refit. Include one new, independently recoverable generation
    # as a local capacity charge in addition to the existing November archive.
    indexes = .050*(.45*identity*identity_life+.30*notes*life(14,.10)+.25*life(30,.4))
    groups["live_search"] = indexes
    tasks = min(.085*rate*days,7.32-4.519334) + .005*rate*days
    generation = 1.10*(4.519334+tasks+.083+indexes*rate)
    if design:
        # Keep the existing census and author sets fully priced. Add new
        # shared keys for both lanes before crediting retired legacy receipts.
        groups["sealed_keys"] = (RATE+50000)*min(days,36)*320/1e9
        # Only the two owners (kind and attributes) are replaced here.
        # Avoid credit on other kinds, or any of the first 36 days.
        for i,group in enumerate(("winners","winners","winners","notes","engagement")):
            tail = (.06 if saturation else .16) if i<3 else (.85 if i==3 else .10)
            retired = RATE*mix[i]*max(0,days-36)*tail
            groups[group] -= retired*500/1e9
        # Only the six time-limited note rank indexes in the note family.
        groups["notes"] -= RATE*mix[3]*max(0,days-121)*.85*530/1e9
    assert min(groups.values()) >= 0
    return dict(base=BASE, task_growth=tasks, recovery=generation,
                **{k:v*rate for k,v in groups.items()})


def total(days, mix, rate, scenario):
    return sum(stock(days,mix,rate,scenario).values())


def benefits(days, mix, rate):
    """Reconcile the four proposed changes independently of stock accounting."""
    ref = stock(days, mix, rate)
    trial = stock(days, mix, rate, "design")
    history = .65 + .35*(mix[3]+mix[4])/(M[3]+M[4])
    eligible = .16*sum(mix[:3]) + .85*mix[3] + .10*mix[4]
    delta = dict(
        graph=ref["edges"]*.30,
        historical=(max(0,days-36)*RATE*eligible*500
                    - min(days,36)*(RATE+50000)*320)*rate/1e9,
        rank=max(0,days-121)*RATE*mix[3]*.85*530*rate/1e9,
        hourly=max(0,days-120)*.017*history*.60*rate)
    assert isclose(sum(ref.values())-sum(trial.values()),sum(delta.values()),abs_tol=1e-8)
    return delta


def frontier(mix, rate, scenario):
    """Bounds, never an instruction to expire entire source or state families."""
    at120 = stock(120, mix, rate, scenario)
    year3 = stock(1095, mix, rate, scenario)
    content = ("notes","other","engagement")
    current = ("edges","lists","identity","winners")
    growth = {k:year3[k]-at120[k] for k in year3}
    fixed = sum(year3.values())-sum(growth[k] for k in content+current)
    state = sum(growth[k] for k in current)
    detail = sum(growth[k] for k in content)
    capacity = LIMIT-fixed-state
    print("  frontier", scenario, "day120 / fixed at Y3 / plus state / content / allowance",
          *[round(v,2) for v in (sum(at120.values()),fixed,fixed+state,detail,capacity)])
    assert isclose(fixed+state+detail,sum(year3.values()))
    if scenario == "saturation":
        reusable = ("operations","recent","secondary","transitions","census")
        # These are break-even tests. No evidence that this much reuse occurs yet.
        reused = sum(year3.values())-sum(growth[k] for k in reusable)
        partial = reused-.75*growth["residual"]
        # Test a flat task high-water after day 120, including the archive copy.
        optimistic = reused-growth["residual"]-2.10*growth["task_growth"]
        print("  break-even: 75% residual absorption / full absorption + flat tasks",
              round(partial,1),round(optimistic,1), "excess after freezing detail",
              round(optimistic-detail-LIMIT,1))


def main():
    for label,mix in (("M",M),("H",H)):
        for rate in (1,1.5,2):
            rows = {}
            for case in ("old","refit","design","saturation"):
                rows[case] = [total(d,mix,rate,case) for d in (90,365,730,1095)]
            assert abs(rows["old"][-1]-({"M":648.3,"H":1152.5}[label]-9.581)*rate-9.581)<.25
            early,year1,year2,year3 = rows["design"]
            gap = max(0,year3-LIMIT)
            tail = (year3-year2)/365
            print(label,rate, "old/refit/design/saturation",*[round(row[-1],1) for row in rows.values()])
            print("  refit/design",*[round(v,1) for v in rows["refit"]+rows["design"]])
            print("  gap GB / post90 cut % / tail MB per day / bytes per insertion",
                  round(gap,1),round(100*gap/(year3-early),1),round(tail*1000,1),
                  round(tail*1e9/(RATE*rate)))
            for d in (0,30,36,90,120,121,365,730,1095):
                savings = benefits(d,mix,rate)
            print("  allowed MB/day after day 90",round((LIMIT-early)*1000/1005,2),
                  "Y3 conditional savings GB",{k:round(v,2) for k,v in savings.items()})
            for scenario in ("design","saturation"):
                frontier(mix,rate,scenario)
            if rate == 1:
                for case in ("refit","design","saturation"):
                    values = stock(1095,mix,rate,case)
                    print(" ",case,{name:round(v,2) for name,v in values.items()})
                print("  design day 90", {k:round(v,2) for k,v in stock(90,mix,rate,"design").items()})
    print("gross source bytes", [round(w*SCALE*1e9/RATE) for w in WEIGHTS])


if __name__ == "__main__":
    main()
