# V2 evidence and capacity worksheet • 17 December 2026 UTC

Support for the [continuation decision](resource-efficiency-v2-sustainability.md). Decimal GB, MB and kB. Prices include indexes, TOAST and forks where measured by total relation size. Estimates beyond a fence show unfunded demand. No candidate savings, purchase, reset credit or implied collection authority.

## What was observed

**Provenance.** Started a separate clean tree at origin/main. No repository AGENTS.md found. Applied [retention cost rules](../../.cursor/rules/retention-query-cost.mdc) and [contributor rules](../../CONTRIBUTING.md). Reconciled operator copies of `production-resource-audit.md`, `resource-efficiency-storage-discipline-v2.md` and `pre-reset-evidence-and-storage-roadmap.md` with the published [execution branch](https://github.com/nostrmash/nostrmash/blob/b963f0d8499458916b34b6bee2273c1d8c2fe071/docs/design/resource-efficiency-v2-execution.md). Those historical inputs were outside main and remain separate. The earlier baseline in that ledger predates the releases at the end.

**Release.** Main and the five healthy containers reported `cc49e068c3a8975ba3af04537bd52cd37a5f2c21` at 11:51. Latest audited migration 175. Exact merge [CI](https://github.com/nostrmash/nostrmash/actions/runs/50038516886), [build](https://github.com/nostrmash/nostrmash/actions/runs/50038517396) and [performance](https://github.com/nostrmash/nostrmash/actions/runs/50038516862) all passed, superseding the pending CI note. Rechecked through the authenticated controller console with read-only PG sessions, 2 s statements, 150 ms locks, zero spill, no parallel readers. Used catalog counters, point probes, limited samples, existing journal and monitoring. No payload export. A wide distinct comparison hit the zero-spill guard and was discarded. Narrow comparisons below completed.

* Nine healthy live checkpoints with recent EOSE, seven configured plus two dynamic. Ten shared attempts/s, one writer, worker-specific concurrency two (other roles inherit a different default), trusted-only, crawler and backfill off. Direct and thread opt-ins on, API fallback read-only outside guarded admission. Compact run 27 succeeded 11:31:59 with 255,302 inputs and 40,632 scores. Qualification disabled and invalidated, zero certificates, versioned audience, qualification shadow and Redis publication off. Continue every SGI hold. See [production handoff](resource-efficiency-v2-execution.md#release-acceptance-and-handoff-17-dec).
* P1 host transition and #193 `e7aaa61` inventory are live. P2/P5 #196 `d393c1b` had 613/613 eligible empty inputs claiming enrichment before and 0/201 after, then 1,743 empty inputs without enrichment claims, 257 applicable with claims, 1,556 earlier first observations preserved in 2k and zero out-of-horizon new materializations in 2k. Target-only hosted reductions were 92.38% and 87.57% WAL for empty claims and first-seen work, 18.78% incremental search buffer accesses and 73.36% aged / 44.34% post-sweep refresh WAL. These are isolated results. There is no matched sustained production savings figure.
* P3 #192 `cbb4e8e` passed two 15-minute stages, positive signed/local/search and negative controls alongside persistent profile admission. P4 #197 `cc49e06` locked profile projection to the canonical winner and refreshed the server clock only on strictly newer losses. Hosted concurrent/replay/expiry tests and 31 live profile samples passed. First-gain evidence remains independent. Verification of mature expiry and refill is still due. All five are shipped.

### Arrival and value

At 11:40, Prometheus 12h increases were about 56,160 valid, 41,874 cached duplicates, 3,458 ordinary duplicates, 156,249 gated, 29,457 bridged and 22,528 census. Duplicate outcomes are 43% of valid plus both duplicate classes. [Processor](../../internal/ingestor/live/processor.go) counts valid on EventInserted. A purged ID can re-enter. Checkpoint failures, lookup lanes and scrape extrapolation prevent an exact census. Last 20 minutes included about 4,915 configured, 842 registry and 225 hydration attempts, 1,245 valid outcomes and 1,251 sampled stored rows by first-seen. Separate denominators. Gate decisions included ~1,141 open accepts (0/3/10002 combined), ~85 accepted notes, 710 untrusted and 346 bridged note refusals, 39 reaction accepts and 83 missing-target refusals. [Gate](../../internal/ingestor/live/gate.go) admits replies with a local parent, applies author trust otherwise, admits target-dependent engagement, and restricts never-loaded trust. Cold coverage changes this mix. Exact attempts and duplicates by kind are unavailable.

**Six disjoint 10-minute windows** starting 00:15 UTC and every two hours through 10:15 on 17 Dec. Indexed first-seen pages capped at 1,800, actual 789/980/798/745/770/898. First-seen can move earlier. Read at 11:55–57 before 24h residence. Counts are stock in those windows, biased by time, retries and age. Q means queued at readback. The last three columns count rows across each cohort.

| Kind | IDs | Distinct signers within kind | Q | Mean stored JSON B | Relay | Claims | Expanded tags |
|---|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1794 | 875 | 1019 | 1583 | 2375 | 8386 | 169 |
| 10002 | 2080 | 707 | 1428 | 499 | 3571 | 9724 | 0 |
| 3 | 501 | 119 | 454 | 7116 | 558 | 2477 | 6 |
| 1 | 296 | 185 | 0 | 795 | 430 | 2215 | 1473 |
| 7 | 114 | 82 | 0 | 641 | 199 | 773 | 365 |
| 6 | 16 | 16 | 0 | 1040 | 33 | 92 | 56 |
| 9735 | 9 | 4 | 0 | 1656 | 16 | 68 | 18 |
| 30311 | 110 | 3 | 110 | 1602 | 134 | 506 | 1392 |
| Other incl. 1059 | 60 | — | 8 | — | 98 | 298 | 2843 |
| Total | 4980 | 1806 | 3019 | 1663 | 7414 | 24539 | 6322 |

60.6% already queued, including 90.6% of contacts. 255 IDs were authored >90 days before receipt, including 225 profiles and 30 notes. Readback found 1,467 winner pointers across the six windows (352/291/235/208/183/198). Of 2,136 IDs with multiple sightings, some had both dynamic sources. Of 1,303 kind-10002 IDs sighted only on the two dynamic URLs, **24 signers, all 1,303 older than their then winner**, none over an hour old at receipt. Among 1,279 adjacent same-signer pairs in sampled signed-time order, 868 were ≤60 seconds apart but only 345 matched content and ordered tags. Even unchanged content can carry newer proof. Within the six windows the pair alone supplied four notes. At 11:20–40 a separate window had three pair-only notes of 84, and 429 pair-only lists of 620. Exclusivity is provisional, since later sightings can arrive. Never treat supersession as zero product value or a permission to discard. The 11:20–40 cohort's 620 lists carried four claims each for profile, hour, attributes and kind. All four have actual effects. A larger attempt budget alone won't fix the mix.

### Same-cutoff experiment • scheduled, 12:07:57 UTC

The controller showed automatic main HEAD, `/docker-compose.epoch.yml`, release finished 11:08:03. Reused the [175 probe](../../scripts/ops/observe-replaceable-retention.sql) predicates, counters and worker log. Split indexed first-seen windows at 16 Dec 11:38, each ≤2k and unsaturated. Covered **all resident sources through the cutoff**, including 357 earlier survivors with no queued debt through the startup cutoff. 2,097 more crossed residence. At 12:07:22, 1,595 of the 1,629 queued were old enough, 34 still young. All due by the pass. Zero current winners, jobs, winning ties, active winner repairs or scoped reservations in that queued cohort. Oldest due source first seen 11:08:00.310 on the 16th, wait ~59m57s.

| Kind | Resident before | Removed | Still present |
|---|---:|---:|---:|
| 10002 | 1556 | 851 | 705 |
| 0 | 835 | 746 | 89 |
| 3 | 50 | 32 | 18 |
| 1 / 7 | 7 / 6 | 0 / 0 | 7 / 6 |
| Total | 2454 | 1629 | 825 |

At 12:07:58.956 the worker reported **1,629 in one call**, 2,466.787 minus 524.539 = **1,942.248 ms** including synchronous work, ~839/s. No error. Post-pass at that cutoff, **zero queued**, 812 winners and 13 ordinary events. Equal queue and event delete deltas leave no evidence of extra missing or unqueued winners. Source windows alone cannot enumerate source-less queue rows. No measured eligible deferrals. The 468 net additional survivors include winners which can still be displaced later. Earlier passes 280 in 415 ms, 356 in 539 ms, 257 on startup in 525 ms. Total 2,522. Meanwhile 74,659→75,525 cumulative queue inserts in 1,005 s (~3,103/h), previously ~2,770/h. These are younger arrivals. The hourly ticker ran immediately at startup. Full batches repeat with a 100 ms pause and moving cutoff. Orphan schedules instead set next due after completion. The recent rate would need at least two calls an hour if all became due together. Neither repeated saturation nor sustained equilibrium is proved.

* Each loser still had five claims from the earlier writer, 8,145 total, and together 3,054 relay sightings. Around the pass event and queue deletes each +1,629, relay +3,054, expanded tags +40, author recent +287. No delete increment for claims, SQL documents, edges, references, hourly activity or daily kind counts. The [SQL](../../internal/store/retention/queries/retention.sql) directly deletes these supersessions. Do not assign the separately reversed engagement/untrusted costs to them.
* 12:07:49.384–12:08:01.009 generated **89.365 MB cluster WAL**. PG added 3.088 MB, most gone by :08. Events stayed 421.502 MB while estimated dead grew 56→1,685, last vacuum 11:32. The 200k event vacuum threshold with zero scale is distinct from insert vacuum. No page-level or per-statement attribution. Check heap and each index separately through multiple refill cycles.
* Pending profile recomputes turned over ~24k inserts and deletes around this interval. Oldest already 136s before the pass. Depth ~51→≥2k→42 by :08. Heap 2.94→.147 MB by :27 after vacuum, indexes still 23.576 MB. Several possible writers include trust counts, list transitions and scheduled discovery rescoring. Foreground and search sampled empty either side. Overlapping 5m windows had canonical p95 8.125/8.139 ms, held fraction .40/.40 and hydration handled ~63/61. Profile depth/drain holds cleared, lease open at 12:09:05. No causal inference.
* **Orphan audit** at 12:05:33 and 12:08:27. Absent source **and claim applied more than one hour ago**, irrespective of when the source disappeared. Oldest 2k still 1,682→1,682. In capped 0.35% SYSTEM samples with repeatable seeds 175 and 17, 32/2,000→84/2,000 and 0/1,642→124/1,663. Sixteen lexical starts (08,18,…,f8), 125 claims each by PK, 0/2,000→25/2,000. Alternate starts ending in 4 had 10/2,000 before. Pages cluster, claims share IDs, samples can move. **No ledger-wide fraction follows.** A complete pass gives actual removals while sources change. A point-in-time orphan prevalence would require representative sampling with uncertainty. The inspected 2k SQL note documents had zero orphans. The six-hour scans are still ahead. A 16 Dec ecosystem rollup marker exists, with completeness subject to the source-loss test in the plan.

### Physical baseline and transition

11:48:29 observer, PG 1.919760063, physical Meili 7.661477888, root available 551.209086976 (14h low 546.174), retained WAL .385876, visible scratch zero. Same budget SHA-256 prefix `d0cf391a6aca`, open lease at 11:57. Timer active, last check successful. Baseline 7.509438464 plus .030 drain leaves **2.817961** of 3 incremental Meili. **11.261238 committed, 43.738762 left** against 55 including 1.680 total commitments. Do not double count them.

| Family | MB | Remaining MB after commitments | MB/day, 12h | Days at max 30m/2h/6h/12h |
|---|---:|---:|---:|---:|
| Canonical | 415.924 | 5924 | 402.21 | 14.7 |
| Claims | 160.629 | 2299 | 158.82 | 14.5 |
| Relay | 176.816 | 2518 | 176.28 | 14.3 |
| Edges | 379.183 | 4521 | 290.79 | 15.5 |
| Lists | 21.864 | 933 | 13.74 | 68 |
| Gains/losses | 87.310 | 1313 | 83.87 | 15.7 |
| Expanded tags | 32.293 | 868 | 49.52 | 14.8 |
| Hashtags / URLs / references | 5.095 / 1.925 / 14.049 | 965 / 968 / 921 | 8.11 / 3.21 / 25.32 | 108 / 282 / 27 |
| Profiles | 71.631 | 1308 | 74.89 | 14.1 |
| Feed/discovery | 94.560 | 1055 | 100.45 | 10.5 |
| Queues | 43.704 | 916 | 4.79 | 191 |
| Historical projections | 7.430 | 928 | 11.56 | 67 |
| SQL search | 22.258 | 878 | 27.33 | 25.8 |
| Other PG by subtraction | 385.089 | pooled | 335.57 | pooled |
| Meili | 7661.478 | 2818 | 155.40 | 8.4 |

PG+Meili daily slopes 1.665 / 1.779 / 1.818 / 1.922 over 30m/2h/6h/12h. Cluster WAL generated at 38–40 GB/day equivalent over these windows. The 30m Meili spike (.336 GB/day) prices 4.2 days doubled, the 12h level 18.1 days undoubled. Shortest PG family stress 5.25 days. The earlier 6.73-day queues estimate was a rollout transient. Queue family peaked at 47.89 MB over 14h and declined from 44.79 around 07:47 to 43.70. At 11:53 pending profile repair had ~16 live, 982 dead, 1.51M inserts and 1.56M deletes, 90 kB heap and 23.58 MB indexes. Jobs had ~26.6k live, 85.8k deletes. Separate 12h dashboard deltas showed jobs −4,299 estimated rows but +.287 MB. This is high churn with retained allocation. Monitor index size against repeated empty troughs and work age. **The purge queue is outside the queue fence.**

The uncovered PG portion is real. At 11:51 event attributes were 32.64 MB, relay memberships 30.16, purge queue 28.98, three trust relations ~68, kind census 16.69 and hourly activity 16.64. Near 11:59 the preceding 12h showed +90,238 estimated edges (+144.64 MB including +119.08 index), +6,773 profiles, +14,078 coordinates, +26,798 follow receipts and +3,896 notifications. Index growth in the same interval was 70.16 of 87.47 MB provenance and 30.84 of 35.88 MB author recent. Gauges have different scrape times. Small or absent series are never zeros.

Meili 11:56 stats reported database 4.571 GB, used 4.549, documents 4,473 / notes 3,654 / profiles 13,923. Physical files showed **4.501 GB tasks**, 738,459 task records, ~.070 GB across three index data files and **3.091 GB in a November snapshot**. The task file grew .1024 MB between two short checks. Preserve both the snapshot and accounting. Neither task expiry nor an index delete implies block release. Distinguish files and task lifecycle before repricing search. No mature 14-day engine cleanup has occurred in this epoch.

## Capacity experiment

Each horizon is days forward from 9.581238 GB. M uses ~112,320 new insert outcomes/day at the spaced mix. H uses the same volume with 30% notes, 10% reposts, 12% reactions, 6% zaps, 18% profiles, 12% relay lists, 10% contacts, 2% others. Multipliers apply to inserted outcomes. Attempt budgets remain fixed. H is demand sensitivity under current service obligations. The shift to 30% notes alone is a fivefold change. A 2× multiplier assumes proportionate identity, graph and receipt growth too.

| Mix / reuse / rate | 30 | 90 | 180 | 365 | 730 | 1095 | Later GB/d | >330 day | Required tail cut % Y1 / Y2 / Y3 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| M strong 1 | 52.6 | 78.6 | 101.2 | 147.7 | 239.3 | 330.9 | 0.251 | 1092 | 0 / 0 / 0.4 |
| M strong 1.5 | 74.0 | 113.1 | 147.0 | 216.7 | 354.1 | 491.6 | 0.377 | 666 | 0 / 10.0 / 42.7 |
| M strong 2 | 95.5 | 147.7 | 192.9 | 285.7 | 469.0 | 652.3 | 0.502 | 454 | 0 / 43.3 / 63.9 |
| M central 1 | 55.1 | 96.8 | 146.2 | 247.7 | 448.0 | 648.3 | 0.549 | 515 | 0 / 33.6 / 57.7 |
| M central 1.5 | 77.9 | 140.5 | 214.5 | 366.8 | 667.3 | 967.7 | 0.823 | 321 | 16.3 / 64.0 / 77.1 |
| M central 2 | 100.7 | 184.1 | 282.9 | 485.9 | 886.5 | 1287.1 | 1.098 | 223 | 51.7 / 79.2 / 86.8 |
| M weak 1 | 61.2 | 136.1 | 242.3 | 460.5 | 891.1 | 1321.6 | 1.18 | 255 | 40.2 / 74.3 / 83.6 |
| M weak 1.5 | 87.0 | 199.4 | 358.6 | 686.0 | 1331.8 | 1977.6 | 1.769 | 164 | 73.2 / 88.5 / 92.7 |
| M weak 2 | 112.8 | 262.7 | 475.0 | 911.4 | 1772.5 | 2633.6 | 2.359 | 119 | 89.6 / 95.5 / 97.2 |
| H strong 1 | 75.2 | 128.8 | 179.6 | 284.0 | 489.9 | 695.8 | 0.564 | 447 | 0 / 44.3 / 64.5 |
| H strong 1.5 | 108.0 | 188.5 | 264.6 | 421.2 | 730.0 | 1038.8 | 0.846 | 258 | 39.2 / 73.9 / 83.4 |
| H strong 2 | 140.8 | 248.1 | 349.6 | 558.4 | 970.1 | 1381.9 | 1.128 | 163 | 73.6 / 88.7 / 92.8 |
| H central 1 | 77.8 | 152.6 | 242.2 | 426.2 | 789.4 | 1152.5 | 0.995 | 269 | 35.2 / 72.1 / 82.3 |
| H central 1.5 | 112.0 | 224.2 | 358.5 | 634.6 | 1179.3 | 1724.0 | 1.492 | 161 | 74.2 / 88.9 / 92.9 |
| H central 2 | 146.1 | 295.7 | 474.8 | 842.9 | 1569.2 | 2295.5 | 1.99 | 108 | 93.7 / 97.3 / 98.3 |
| H weak 1 | 82.2 | 194.9 | 354.2 | 681.8 | 1328.1 | 1974.4 | 1.771 | 167 | 72.3 / 88.1 / 92.4 |
| H weak 1.5 | 118.6 | 287.6 | 526.6 | 1017.9 | 1987.3 | 2956.7 | 2.656 | 106 | 94.2 / 97.5 / 98.4 |
| H weak 2 | 154.9 | 380.2 | 698.9 | 1354.0 | 2646.6 | 3939.1 | 3.541 | 77 | early / early / early |

Tail cut is the reduction in growth after day 90 needed to fit 330 at that horizon. “early” means insufficient even with no later growth. For M central the allowance through year three is .232 GB/day at 1×, .189 at 1.5×, .145 at 2×. H gets .176 / .105 / .034. No positive perpetual slope works. An apparent year-one pass relies on absorption of churn, delayed winner saturation and bounded details. With zero reuse, M at the matched rate reaches 330 in about 167 days. Preserve the [earlier sensitivities](resource-efficiency-v2-execution.md#content-heavy-capacity-sensitivity) as adverse controls. The old 24% and 67% year-one cuts used 2.16 GB/day, higher volume and a .90 GB/day tail. Substituting a younger 12h anchor and **assumed** lower residuals explains the difference. There is no measured improvement of that magnitude.

### Reproduce and replace the assumptions

The [observer](../../scripts/ops/observe-continuous-ingest.py) measures these groups once. Split .17628 relay into .118 first and .05828 later using 4,980/7,414. Split .10045 feed/discovery into .072 recent and .02845 source-linked, .02733 SQL into .012 source and .01533 identity. Assign the .33557 PG remainder provisionally to .032 attributes, .026 purge, .100 identity/trust, .035 census/distinct, .009 receipts, .017 hourly and .11657 unknown. **These splits are assumptions** informed by catalog size and the separate 12h deltas. First sighting + attributes + canonical + claims + all tag/link families + nonrecent feed/discovery + source SQL total .83764. Divide it by relative kind weights using the [previous signed fixture prices](https://github.com/nostrmash/nostrmash/blob/cf59148b63b28394f5f8e76717fdeaeb4ebcda32/benchmarks/storage/pre-reset-observations.md), fan-out above, .30 kB per claim, .38 per tag, 1.35 for first relay and attributes, and estimated remaining auxiliary costs. Scaling fits M by construction. Validate the very skewed “other” bucket separately. Do not extrapolate rare kinds to set a live limit.

All slope fractions, breakpoints and H elasticities below are assumptions. Two days allow residence and reuse, 30 days approximate slowing identity discovery, 32/35/90 approximate detail turnover. A residual on a windowed family models imperfect page reuse or exceptions. Metadata starts near the observed unqueued fraction, then depends on **new coordinates**, including new addresses on existing keys. H keeps contact pressure roughly flat, scales half of identity with profiles, 35% of persistent facts and 25% of unknowns with content, and splits engine growth between identity, note and common task work. No assumption that deleting a note recovers its historical cost. Refit with co-aged cohorts and physical high-water marks.

```python
# Decimal GB from 17 Dec. All forecasts are gross requirements.
B = 1.919760063 + 7.661477888
# 0, 10002, 3, 1, (6/7/9735), rest incl live and wraps
m = [1794,2080,501,296,139,170]
M = [x/4980 for x in m]
H = [.18,.12,.10,.30,.28,.02]
# kB per event, only relative weights. Includes one sighting.
raw = [3.2,2.6,13.4,3.8,3.1,4]
claims = [8386/1794,9724/2080,2477/501,2215/296,933/139,804/170]
tags = [169/1794,0,6/501,1473/296,439/139,4235/170]
extra = [.15,.10,.15,3.6,1.3,1.2]
w = [x+.30*y+.38*z+u+1.35 for x,y,z,u in zip(raw,claims,tags,extra)]
scale = .83764/sum(x*y for x,y in zip(M,w))
# early retained metadata, mature metadata, note, engagement, other,
# secondary/recent, graph, identity, transition, residual, Meili
cases = {
 'strong': (.28,.06,.65,.02,.4,.02,.08,.12,.02,.15,.15),
 'central':(.40,.16,.85,.10,.6,.10,.27,.35,.10,.40,.45),
 'weak':   (.70,.45,1.0,.40,.9,.45,.65,.75,.45,.80,.85)}
def parts(d,mix,case):
    a,b,n,e,o,u,g,i,t,x,j = cases[case]
    def life(h,f):
        return min(d,h)+f*max(0,d-h)
    md = min(d,2)+a*max(0,min(d,30)-2)+b*max(0,d-30)
    N,E = mix[3:5]
    # unchanged graph pressure at equal volume, fewer profiles in H
    identity = (.5+.5*mix[0]/M[0])
    content = (N+E)/(M[3]+M[4])
    core = [scale*z*y for z,y in zip(mix,w)]
    return dict(
      winners=sum(core[:3])*md, notes=core[3]*life(14,n),
      engagement=core[4]*life(32,e), other=core[5]*life(35,o),
      sightings=.05828*life(30,u), recent=.072*life(90,u),
      graph=.30453*life(30,g), identity=.19022*identity*life(30,i),
      transitions=.08387*life(35,t), queues=(.00479+.026)*life(2,u),
      census=.035*life(35,t),
      facts=(.01156+.009+.017)*(.65+.35*content)*d,
      residual=.11657*(.75+.25*content)*life(90,x),
      engine=.1554*(.45*identity+.30*N/M[3]+.25)*life(30,j))
def project(mix,case,r,d):
    return B+r*sum(parts(d,mix,case).values())
assert abs(sum(parts(1,M,'central').values())-1.92186)<1e-8
for mix in (M,H):
    for case in cases:
        for r in (1,1.5,2):
            days = (30,90,180,365,730,1095)
            v = [project(mix,case,r,d) for d in days]
            slope = (v[-1]-v[-2])/365
            need = ['early' if v[1]>=330 else round(max(0,1-(330-v[1])/(slope*(d-90)))*100,1)
                    for d in days[3:]]
            breach = next(d for d in range(1,2001) if project(mix,case,r,d)>330)
            print('|','M' if mix==M else 'H',case,r,'|',
                  ' | '.join(str(round(y,1)) for y in v),'|',round(slope,3),'|',
                  breach,'|',' / '.join(map(str,need)),'|')
```


## Ownership and loss register

Use [175 retention SQL](../../internal/store/retention/queries/retention.sql), [worker jobs](../../internal/jobs), [operations](../operations.md), [graph contracts](social-graph-integrity.md), [derivation](../../internal/derivation) and [read paths](../../internal/store/read) together. The ordering below prioritizes plausible **enduring growth and leverage**, with notes moving ahead of all other groups in H. Current-state cardinality can be unbounded even with one row per key. A rebuild requires the exact input set, versions, barriers, watermark and catch-up. External relay recovery is never assured.

| Priority · owner and class | Source, amplification and consumers | Lifetime, cleanup, reconstruction and cost of loss |
|---|---|---|
| 1 · ingest, signed originals | `events` text PK, author/kind/time, first-seen and ordered seeks, structured data plus signed JSON/TOAST. Native, Primal, ID batches, author pages, thread, search, replay, SFS. | Trusted roots, linked kind-1 children and exceptions can persist indefinitely. Selected untrusted kinds require both 14-day clocks, nonempty snapshot, candidate and final gates, no protected job and no qualifying child edge. Daily scan plus deferred author repair. Kind 1111 admission is separate. Unknown missing parents remain unknown. Preserve signed fields, ID, signature and canonical tag order for every retained promise. `store/reply_moderation.go` blocks spam with bounded daily samples or stores a compact linked representation for confirmed patterns. `events_canonical.go` still keeps the signed compact reply but skips normal sightings and projection work. |
| 1 · derivation, signed coordinates and current state | `replaceable_state` keyed by signer/kind/d, latest lists, profiles, bookmarks and addressable articles/live/video. Trigger plus losing derivation enqueue by ID. | One active coordinate can require every signed tag. Arbitrarily many addresses per key. Hourly 24h residence for queued losers, job/dead, tie and relay repairs guarded. Current and repair inputs stay. Losing raw is ephemeral under this policy. Pointer is rebuildable only from complete eligible inputs with deletion precedence. No cross-address compaction. |
| 1 · ingestion, attribution history | `event_relays` keyed by event and exact URL, first marker, time and author/relay indexes. Seen-on, relay rankings, propagation and overlap, author analytics. | For ordinary events, one earliest plus secondaries per source. Six-hour sweep of nonfirst observations after 30d, source cascade earlier. Earlier arrivals and URL ties matter. Irrecoverable observations. Yesterday-only rollup cannot recover expired inputs. Preserve daily facts, completion and known gaps. |
| 1 · derivation, exactly-once evidence | `applied_stat_deltas` PK event/projection plus age index, one per applied effect. Incremental author stats, ecosystem, reversal and retry. | No live TTL. Absent source and **applied_at** older than 1h, six-hour cursor sweep. Restore with counters. Missing receipts cannot be inferred from aggregate values. Separate lifetime increment semantics from reversible counters before shortening or accelerating cleanup. |
| 2 · SGI, graph and proof | Signed kind-3 list, `contact_lists_latest`, `follower_edges` exact pair PK, reverse and source FK paths, incoming time/source/follower seek, certificates. Trust, mutual, native/Primal followers and relationship witnesses. | Current edge count follows distinct relationships. Replacement updates even retained evidence. Rebuildable under exact winner lock, certification invalidation, counters and version gates. No synthetic gains on repair. Pruning a source can invalidate all outgoing evidence. No list means unknown. Keep inactive SGI metadata and holds. |
| 2 · identity and trust, current plus external history | Profile winner → `profiles_latest`, fields, external identities, normalized NIP-05, account state, first-seen, public stats. Trust seeds, snapshots, global scores, reachability, staged generation and related-profile cache. | One or more indexes per key. Unbounded keys, idle cleanup off. Reparse matching signed winner, recompute rank from exact graph and policy, refill related cache lazily. Preserve external verification, moderation, earliest and carried counters, roots and last valid publication. Never turn an expired proof into a verified identity. |
| 3 · search, projection plus operational state | Migration 036 triggers, `search_documents` PK, identity, stored vector, partial trim index 162. SQL fallback, exact signals, generic sync. Meili profiles, notes and generic indexes. | SQL note body trimmed to 280 characters at 30d, delete trigger and independent six-hour orphan page. Broad fallback scans despite result limits after 130. Meili named profiles can grow, one live activity per address, note stream 14d, six-hour prune, ID sync can reintroduce older activity. 480-rune note and 280 about/body prefixes. Preserve ranking, aliases, settings, generation, durable dirty keys, failed-task evidence and engine outage paths. Rebuild only if temporary coexistence fits. |
| 3 · engagement and analytics, mixed history | Thread edges, unresolved targets, summaries, contributions, emoji, comments, reposts, zap and poll facts, creator milestones and age series (163–165), target totals, public counts. Event and inverse indexes, per-target aggregates. | Engagement selection **6/7/1018/1059/1311/9321/9735** at 32d authored age, wraps also at 48h residence. Kind 16 passes target gating but is absent from both this and untrusted lists (7 rows found). Verify intent. Reverse specified author deltas transactionally, cascade dependent rows, preserve surviving lifetime totals, milestone coverage and replay closure. Migration 165 preserves one correction-capable source contribution for enrolled targets through the 90+30-day comparison and curve window, with signer-checked revocation. Lost individual actions cannot be reconstructed from totals. |
| 3 · author and ecosystem, historical facts | Hour/day, media, hashtag, topics, discovery activity, creator time zones and window stats, fingerprint + author, kind/client counts and unique sets, census-only events, relay health and daily snapshots. | Per actor × bucket/key or unique association. No general hourly/day expiry. Discovery 24h/7/30d, analytics supports 7/30/90 though default refresh subset, follower activity four complete local weeks, spam bursts. Daily prunes selected participant/census/kind/client sets after 35d, hashtag/domain author detail ~40d, relay adoption 30d. Census seen_day uses authored UTC day. Preserve distinct memberships, first observations, rollup provenance and incomplete days. Recompute windows only from complete bases. |
| 3 · notifications and messaging, history | `primal_notifications`, seen/unread, count and DM state, follow fingerprints (158), source interactions. Recipient/time, dedup and pairing indexes. Primal, account and personalized reads. | No universal expiry. Follow presentation uses gain facts, receipts persist to prevent duplicate alerts. Source loss may end detailed rendering. Counts, read state, receipts and other notification history survive independently. No rebuild from current edges. |
| 4 · ingest and enrichment, derived fan-out | Signed array → allowed positions, p lookup, event attributes/expiry, hashtags, URLs, source and inverse references. Media, moderation, DM, language, topics, bookmarks, thread, replay. | Event FK lifetime plus filtered tag and untrusted link passes. Existing 3/p and 10002/r suppression. Sparse projections recoverable only before source expiry. Dropping positional facts changes interpretation and incoming reference queries. Missing expiry facts defeat deletion. |
| 4 · discovery and feeds, read models | `author_recent_events` generic projection with PK, author order, FK, projected and authored time indexes. `author_feed_events` top-level 1/6 and feed backfill cursor. Note stats, trusted note/profile overlays and ranking. | Recent 90d and 200 target every 6h, cap checks 500 offenders among 5k touched in 7d. Filtered pages may underfill. Replies read events separately. Feed follows source lifetime. Stats support counts beyond discovery. P5 gates overlay creation at 31d for 30d queries, stale overlays use projection clocks 24h/6h. Rebuild exact version, trust and visibility. Do not merge feeds. |
| 4 · graph analytics, transition history | Signed predecessor and successor differences → gain/loss pair PKs with time and evidence, legacy daily facts. Creator shares, rising, Primal page, notifications, profile and account stats. | First gain within retained pair survives regain, 32d from insertion every 6h. Latest strictly newer loss refreshes server clock, 35d daily. Authored time drives windows. Neither table is a complete transition log. No summing pair counts or reconstructing from current edges. Preserve source IDs, previous clock and unread facts. |
| 5 · deletion, moderation and repair authority | Processed kind 5, deletion event and address barriers, relay config heads/roles, repair ownership and notices (135–160), NIP-40. Native/Primal, identity, admission, anti-resurrection. | Raw processed requests 14d, orphan event targets 30d daily subject to predicates, retain barriers for existing targets and separate address fences. NIP-40 expiry +24h, bridge and untrusted paths have distinct transactional reversals. Restore barriers before serving or replay. Never infer absence of a delete from missing raw. Kind 5 is author-gated, so some third-party untrusted removals may never be observed. |
| 5 · runtime, operational and cache | Jobs/idempotency and terminal indexes, profile/author/search queues and tokens, checkpoints, registry/probes, leases, invalid rows, schedules and cursors. Redis epoch caches and ranks. | Successful/dead jobs 6h/168h every 15m, invalid payload trim 7d and rows 30d, pending and repair until acknowledged. Verify single-batch limits, probe history and unresolved age. Restore checkpoints, outstanding claims, probe ownership, dirty-on-re-mark and epoch before producers. Never evict correctness state with cache policy. |

In addition to the register, migration 167 tracks live subscription intervals by relay, filter group and start. Interval ends extend on progress. History grows with reconnects. Configured relay intersection minus unresolved work supports verified creator comparisons. Keep the evidence for every claimed comparison. A connection checkpoint alone is insufficient.

**Pricing the alternatives.** At H the initial source price of notes is ~.418 GB/day. A fixed working set of 120 days of that stream would occupy ~50 GB before older obligations, engine and independent history. A 30-day working set would occupy ~12.5 GB and would break the existing 90+30-day evidence model without exemptions. Neither is a deletion proposal. For a finite portfolio, a hypothetical 40 MB/day combined metadata, graph and identity allowance could pay ~16.1 MB for 10k net edges and ~9.9 MB for 5k new latest profiles, leaving only 14 MB for winning originals, relay facts, identity relations and trust indexes. At 5.91 kB per profile source even 5k new winners would need ~29.5 MB. Always test the combined price. This is why count limits on notes or users alone are insufficient.

The most promising historical reduction is retiring **only proven out-of-window supporting buckets** while retaining independently durable totals, coverage, corrections and identity evidence. Direct aggregations by day/hour already exist. Counts of recipients, followers and actors across boundaries require exact sets or independently computed full-window results. Creator and moderation evidence may outlive sources. Defer any expiry for which a repair or consumer lacks an equivalent retained input.


## Review triggers and cost checks

**17 Dec 12:03:34 follow-up.** Free 551.832, PG 1.937070, Meili 7.662854, retained WAL .385876, scratch zero. Same budget. On 162 overlapping ≥30m and 144 ≥2h journal comparisons over the preceding 14h, upper sample p95 rates (MB/day) were queues 158/52, feed 163/156, edges 568/416, tags 113/77, profiles 172/148 and Meili 364/299. Overlapping samples are useful for stress testing only. Doubled p95 would exhaust queue slack in 2.89/8.88 days, feed in 3.24/3.37, Meili in 3.87/4.71. The queue jump did not persist. Feed merits an earlier **18 Dec decision on whether a replacement must be staged**, before the 20 Dec advisory. No automatic change. Follow the actual first limiting family, even if it rotates.

**12:08:36 most recent comparable reading.** Free 551.844966, PG 1.943828, Meili 7.663694, WAL retained .385876, scratch zero. Same budget, **11.287522 committed of 55**, 43.712478 left. Four PG+Meili rates now 1.9040 / 1.8098 / 1.7594 / 1.8841 GB/day. Meili slack 2.815745 at .37923/day peak gives 7.42 days. Profiles .074793 GB with 1.30521 left at .1775/day gives 7.35 days (2h .09919, 12h .072), feed .096412 with 1.05359 left at .12237/day gives 8.61 days, expanded tags .032702 with .86730 left give 15.67 days. Queues .043737, .91626 left, shrinking over 30m, +1.27/3.60 MB/day over 2/12h. Shortest doubled current runway ~3.68 days. Use matched windows above for the model so every family has the same clock.

**Physical test.** At the 11:48 anchor the earlier usable-root estimate of 618.71 leaves ~57.92 occupied outside measured PG+Meili, including retained WAL, ordinary Redis, platform, images and other consumers. Keep earlier planning provisions separate (35 OS/images, 10 Redis, 15 WAL/temp, 35 deployment/recovery, 15 bursts, 100 free). Use lower of current and comparable trailing low minus 100, adverse growth through recovery (minimum 7 days, stress ≥40.74 GB or higher measured decline), independent obligations, drain, WAL/scratch and rollback. For illustration using the earlier 537.185 low and charging 15+35+15 incremental peaks plus 5 and 1.680 commitments leaves 324.765 GB **physical** before any further independent peak. Refresh comparable lows, charge shared peaks once, require strict headroom for worse of forward/abort including old and new artifacts. No proof of a second full local copy at maturity. Ordinary operation must also pass 330 and tighter transition tests. Keep the existing provider recovery uncertainty until a coordinated restore is verified.

**Checks on extrapolation.** M central post-90 MB/day by group is 106 metadata-linked, 70 notes, 3 engagement, 39 other sources, 6 later sightings, 7 recent, 82 graph, 67 identity, 8 transition, 3 queues, 4 census, 38 facts, 47 unknown, 70 engine (rounded). At H central the leading loads are 355 notes, 147 engine, 112 unknown and 112 facts. The engine includes operational history. Keep cohorts for tasks separately from documents. At 1.61 kB per old indexed edge, each additional 10k **net** edges/day adds 5.88 GB/year. M's graph tail is equivalent to ~51k/day if all edge bytes, well under the current ~180k/day startup estimate. At ~1.98 kB per old latest profile, 10k new identities/day adds 7.23 GB/year for that table alone. A million retained new notes at the weighted source price cost ~12.4 GB before engine and independent history. An extra 10k durable receipts/day at ~157 B each adds .57 GB/year. These are perturbations within the model, never additive savings.

### Decisions on earlier prototypes

See [paired results and reopening tests](resource-efficiency-v2-execution.md#selection-decisions) and [exact graph benchmark](../../benchmarks/social-graph/README.md). Historical 403.07 GB PG including 230.74 indexes and 34.97 GB Meili included one-time loads, aging and obsolete data. The old matched week added 26.37 GB PG, including 14.96 GB tracked indexes. Provenance +3.48, profiles +3.05 and recent +1.61 GB explain why tiny current families still matter.

* #156 (`2393ddd`) code layout saved 11.1% but reused orphan pages and cold worker missed. Per-projection existence probes can be shared inside an unchanged page, independent of encoding. Do that only if measured maintenance load warrants it. #160 (`b9d790f`) conversion simplification still left hot reconstruction and bulk costs. Preserve signed JSON. #161 (`ddbc054`) small selective-tag yield does not pay for replay risk. The concentrated tail above warrants characterizing tag fan-out by other kind, not relaunching the same omissions.
* #159 (`3860de0`) dictionary added 159 µs to seen-on p95 and shared insertion complexity. #164 (`e166a41`) removed the directly seekable witness order. Exact deep ties, proof and recovery need a different design. #191 (`f72cac2`) density benefit cost 3.49 ms extra concurrent replacement p99. Keep bulk rewrite and fillfactor 90. #195 (`046ec2e`) global compression worsened repair p95 by 2.87 ms where repairs already constrain work. The queue family and retained WAL do not justify these trade-offs. `projection_replaceable_lists.go` already limits dirty targets by symmetric difference. A retained follower still needs the new signed source and ordering timestamp. The prior 8,914/8,992 unchanged memberships did not make per-edge updates cheaper than bulk replace (10.48 s/753 MB vs 5.03 s/501 MB).
* The earlier candidates listed here remain outside main. The [December 17 PR consolidation](pr-backlog-consolidation-2026-12-17.md) records archived and rejected candidates, exact heads and current successors. Reopen only on material aged cost, a changed mechanism that addresses the failed gate and net benefit after migration. Index replacement requires demonstrated consumer parity, including foreign-key cascade cost.

## Implementation ledger

17 December UTC. Main was `cc49e068c3a8975ba3af04537bd52cd37a5f2c21` when implementation began. Coolify reported this revision with all roles and edge healthy. The epoch audit still showed migration 175. Requirements and measurements from the planning commit remain above.

| Work | Implementation | Release decision |
|---|---|---|
| A | Relation and cutoff probes, committed scan counters, cursor resets, pass timing and profile queue producer attribution. [#198](https://github.com/nostrmash/nostrmash/pull/198) | Exact CI, build, protected and API/WS checks passed on `b60a218`. Merged as `7214331bd649d6ddcbbb859f6e0480bffbb44735` at 13:08:28. Production verification follows below. |
| B/C/E | Signed replay fixtures, author-day wire fixture, lane/kind outcome counters and offline trace comparison. [#199](https://github.com/nostrmash/nostrmash/pull/199) | Hosted DB fixtures, CI/race, build and protected/API/WS checks passed on `8acff9b`. Merged as `931fca74ed466105a20730a4402b4fe584b57255` at 13:10:54. Historical semantics and relay ordering are preserved. |
| Search | Skip verified matching startup settings and exercise supported task cleanup and same-version snapshot recovery on fresh hosted containers. [#200](https://github.com/nostrmash/nostrmash/pull/200) | Hosted search rehearsal, CI/race, build and protected/API/WS checks passed on `b4e9a15`. Merged as `2dfaecc7aed7ca9bbcd88d9c2fd88a83bc661fee` at 13:16:10. Production removal requires a separate decision. |
| C relay attribution | Stable bounded slot counters with private assignment mapping. [#202](https://github.com/nostrmash/nostrmash/pull/202) | Exact CI, race, build, protected performance, signed lookup and API/WS checks passed on `5be1589`. Merged as `6c1da523279e297e7e30eab6853f5884f94268b7` at 13:55:58. |
| Profile repairs | Preserve forced follower repair during the unrelated projectionless cleanup. Coalesce identical unclaimed forced marks and retain the re-mark of claimed jobs. [Draft #201](https://github.com/nostrmash/nostrmash/pull/201) | Production deletion-path change requires owner approval and a measured repair drain. The two commits can be considered independently. |
| D | Current supersession SQL and eligibility retained. | First measured passes cleared their debt. Record the next comparable scheduled cutoff before considering a change. |

### Continuity and profile work

12:43:48 observer reported 551.724 GB available, PG 1.984, Meili 7.666, retained WAL .453, scratch zero. Including 1.680 of commitments, transition use 11.330, remaining 43.670. At 12:38 the remaining family limits included feeds 1.052 GB, profiles 1.303, tags .865 and queues .916. Queue-depth and drain holds recovered. Current allotments remain under v1. The 12:30 alert service ran successfully. The scheduled 14:55 and 18 Dec 07:55 observation timers were present.

At 12:48:46 the catalog reconciled 1,987,884,735 PG bytes to 1,589,452,800 covered by the observer's family limits, 380,772,352 other user-relation bytes and 17,659,583 outside user relations. The 14 largest unfenced relations total 284,966,912 bytes. Major components are relay memberships 31.38 MB, canonical attributes 33.47 MB, purge queue 29.75 MB, three serving trust relations 69.67 MB, global ranking stage 13.80 MB, replaceable pointers 20.06 MB, hourly history 17.62 MB, census 17.30 MB and daily kind authors 13.62 MB. These are allocated bytes including indexes. There is 95.81 MB in the smaller unfenced relations. Classify them with the catalog report before using the residual slope as a single economic input.

The discovery rescore log reported 14 enqueues at 12:07:57. The trust refresh completed at 12:08:01 with 29,612 rows after the trusted-follower recount. The 12:38 refresh completed with 30,113 rows. Between 12:33 and 12:48, PG showed another ~27.6k pending profile inserts and deletes, with only 16 estimated live rows and ~23.58 MB of index allocation at readback. This narrows the likely source to trust recount/repair. It does not by itself quantify repeated keys. The profile queue has a source-level defect worth testing. `purgeProjectionlessProfileStats` ignores `requires_public_stats`. A follow target without authored events or engagement can repeatedly lose its forced mark before the absolute repair creates its missing header. The store already has a guard that re-marks claimed repairs. #201 protects that mark in the bounded page and adds the coalescence guard for unclaimed repairs. A first successful repair wave may increase actual work versus prematurely discarding the marks. Measure initial legitimate repair volume and rate against profile queue holds and foreground SLOs before considering release.

At 13:34:12 a second catalog read attributed **408,016,575 bytes outside the 15 family meters** on a database of roughly 2.023 GB. The 20 largest unfenced relations split into 120.80 MB current state (including relay memberships, published trust and replaceable pointers), 69.57 MB history and supporting receipts (hourly facts, census and day membership, first observations and follow receipts), 51.48 MB operational or build staging (purge queue and trust staging), and 90.73 MB rebuildable serving projections (event attributes, trust ranks and profile discovery). A source-linked projection is rebuildable only over the retained source and applicable coverage. Smaller user relations were 57.77 MB and bytes outside user tables 17.68 MB. Keep these allocations in their lifecycle groups when refining the residual forecast. Current state overhead must be tracked separately from temporary queue and rebuild high-water.

**Before the scheduled orphan passes at 13:32:37.** The 2,000 oldest claims still contained 1,682 absent-source claims older than the one-hour grace. The oldest eligible sampled application time was 16 Dec 08:59:55. A separate 2,000-claim sample from eight primary-key starting points contained 60 eligible absent-source claims and zero under grace. It found an oldest eligible application time of 16 Dec 11:44:06. In 1,988 note search documents from corresponding starting points, no sampled source was absent. These are bounded selection samples. Application age alone does not date when the source disappeared, so it cannot establish overdue orphan debt. Both jobs have a six-hour interval. Use full wraps and a matched post-pass sample to test whether maintenance actually cleared the eligible cohorts.

### Meilisearch lifecycle

Running 1.56.0, digest as pinned in CI. At 12:32 the engine volume used 7.666 GB, with 4.503 GB under tasks, 3.091 GB in snapshots and .071 GB of indexes. The one snapshot dates to 1 Nov 18:08 UTC, with a matching successful snapshot task enqueued at 18:02. Its current operator owner and recovery objective are unverified. It predates the December epoch and lives on the same host. Preserve it until its recovery use and replacement are explicitly decided. No automatic snapshot environment setting or previous task deletion was visible. At 12:39 /stats showed 4.575 GB allocated and 4.553 GB used for the database, excluding associated snapshot files. The API reports combined engine bytes. It does not identify free task pages on its own.

At 12:39 the task service had 738,994 records, including 738,978 successful, 5 failed, 11 canceled and no pending tasks at that instant. About 16.8k tasks/day extrapolated from 748 in 64 minutes. At 12:49 there were 846 new tasks since 11:35, of which 837 document updates (130 notes, 341 profiles, 366 generic). Six settings tasks coincided with the last release. 698,793 successes finished before 3 Dec 12:00. Per-index counts do not measure redundant updates. Superseded IDs can still mark changed profiles or documents, including normalization and retry. Skipping those tasks would require proving exact document equality and coherent concurrency at every writer.

At 13:36 the deployed search worker reported one sweeper at 10 seconds, with a 40-item batch limit. One capped task API page since 13:07 contained all 323 successful document updates in the interval. Generic documents were 126 tasks for 352 inputs, median 2 and p95 7. Notes were 57 for 188, median 3 and p95 7. Profiles were 140 for 669, median 5 and p95 9. The largest batch held 17 inputs. At 13:37 the oldest pending sync was 9.63 seconds. These small batches justify a disposable cadence test. Replay the same recorded mark timings through the 10-second control and a 20-second off-production trial, preserving independent note/profile policies and a full-batch fast path. Compare per-index tasks, freshness p95/p99, retry, re-mark, CPU and task allocation. Stay within the existing freshness gate or seek an explicit owner decision about the user-visible trade-off. Keep profile and note claims separate. The current separation prevents slow note commits from stalling the profile queue. In a narrower fully returned sample through 13:36:35, grouping emitted task timestamps by 20-second buckets and all 20 whole-second phases would put 656 profile inputs into 75–79 tasks versus 138 actual. The 57 note tasks stayed at 57 under every phase. This prices a profile-only trial. Enqueue timestamps are downstream of PG marks and claim selection, so the grouping is a counterfactual and provides zero savings credit. Do not extrapolate generic tasks from it.

At 1.56.0, automatic cleanup starts at one million tasks and queues up to 100,000 old terminal records for removal. The shipped binary fixes this count threshold at one million. The built-in selection includes old failed and canceled tasks as well as successes. Its trigger is not the proposed operator lifecycle. At 13:44 there were 739,669 total tasks and just 16 failed or canceled, all from August. The five failures were one ambiguous primary key, two index-already-exists and two index-not-found results. Cancellations were nine document updates, one index deletion and one cancellation task. At the sampled rate the automatic threshold is about 15–16 days away. Recheck on 20 and 24 Dec. Keep any required failure or recovery evidence in the existing operational record before the built-in purge can remove it. The matched engine runway of about 16.6 days is comparable to that deadline. Never count the automatic cleanup as a return of filesystem blocks. The exposed index compaction implementation targets an index, not the shared task store. A snapshot copies the task DB and indexes in compact form to scratch and packs a new temporary archive before replacing the named snapshot. A same-version import requires a fresh DB directory. Version 1.56.1 fixes a task-database map sizing problem during snapshot creation and includes security fixes. Review an engine patch and same-version recovery separately from the lifecycle decision. [Pinned scheduler](https://github.com/meilisearch/meilisearch/blob/v1.56.0/crates/index-scheduler/src/queue/mod.rs) · [Threshold configuration](https://github.com/meilisearch/meilisearch/blob/v1.56.0/crates/meilisearch/src/lib.rs) · [Task deletion API](https://www.meilisearch.com/docs/reference/api/async-task-management/delete-tasks) · [Snapshot mechanism](https://github.com/meilisearch/meilisearch/blob/v1.56.0/crates/index-scheduler/src/scheduler/process_snapshot_creation.rs) · [1.56.1 release](https://github.com/meilisearch/meilisearch/releases/tag/v1.56.1)

**Approval candidate.** Start with successful ordinary document tasks finished at least 14 days ago. Preserve every pending, processing, failed, canceled, snapshot, settings, swap and recovery task. Select 500 oldest explicit IDs per operation using the bounded task API and verify the status, type and cutoff in the DELETE filter. Wait for the maintenance task to reach terminal status and verify the same UID and count before considering another page. Stop for search backlog, failed waits, pressure, new recovery or overlap. A ceiling of three 500-ID batches/hour would allow 36k/day, ahead of the observed 16.8k/day. Stage a single supervised batch first, measure actual work, latency and refill through at least three cycles, then price a catch-up period. At that ceiling, about 36 days would be needed to retire the sampled excess while processing 16.8k arrivals/day. A faster drain requires new measurements and scope approval. Logical deletion is irreversible. Confirm older successes are unused in client retries, archive any audit summaries needed and verify a recovery generation before approving execution.

**Price the task stock separately.** 4.503 GB allocated over roughly 739k records is about 6.1 kB per record across this mixed, aged population. At 16.8k tasks/day a 14-day rolling population would be ~235k records and ~1.43 GB at that unit price, before persistent failures, protected task types and allocation high-water. At 1.5× and 2×, assuming task rate scales proportionally, the corresponding stocks are ~353k and ~470k records, ~2.15 and ~2.87 GB. These stock sensitivities neither replace the current 4.503 GB of task-file blocks nor add separate savings to the capacity worksheet. At the proposed 36k/day maintenance ceiling the initial 684k excess would take ~36 / 63 / 285 days to clear at those arrival rates. The built-in one-million-record threshold would correspond to ~6.1 GB at the same unit price if task mix and reuse remain comparable. It bounds record count, while actual file allocation depends on payload and reuse. Reprice the physical baseline and high-water using the measured workload after supported cleanup, allow separately for index data, and treat any indefinitely preserved task categories as residual growth.

Keep the November snapshot until a replacement has an owner, offline or independent recovery coverage, same-version import proof, search/query parity and a checked point for durable retry catch-up. If filesystem reclamation becomes necessary, compare a restored compact snapshot in a separate volume. Price old DB + old snapshot + new scratch + temporary archive + restored copy + catch-up through rollback. Use actual allocated blocks and allow for simultaneous copies. Snapshot and archive permissions and keys are part of recovery. The old volume and checkpoint remain authoritative until validation. Neither the currently allocated 4.503 GB tasks nor the 3.091 GB archive is available as approved credit. Check both residual and high-water behavior after maintenance.

### Storage candidates beyond the current release

* **Correctable historical counters.** Keep per-projection receipts for the named exact replay/correction horizon and use a finalized, explicitly incomplete state outside it. Test replay across the canonical and receipt sweeps with #199. Compare the 35-day existing-receipt option against a fixed binary ID set per supported scope. A binary identity alone still needs exact projection ownership, a cursor and replay eligibility. A probabilistic set may suppress a legitimate event. Neither historical contract nor table representation changes in this tranche.
* **Bounded supporting hour buckets.** The 30-day discovery and four-week local-time reader use windowed hourly facts. Preserve 90-day activity windows and correction boundaries and reproduce weekday/DST tests. The SGI first-import guard counts every hourly bucket, including old and zero rows. Run a fixture with thousands of older buckets plus a newest accepted row, feed its exact input count to the limit checker, and compare a cap-preserving per-author old-row tally while keeping scope and outstanding repairs intact. Test recovery using durable history and corrections. A prune or new tally requires separate approval. Current hourly provision is only ~6 GB/year under M.
* **Relay search rows generated from checkpoints.** Migration 036's enabled `trg_search_document_relay_upsert` runs after every live checkpoint write. On 17 Dec at 14:28, PostgreSQL reported 123,504 checkpoint updates and 169,554 SQL search document updates, of which only 2,006 were HOT. The trigger executes a search-row refresh on those checkpoint updates. All 11 relay rows matched the live checkpoint aggregation for identity, title, body, aliases, popularity, effective freshness and trust score. A like-for-like read at 14:38 showed 410 more checkpoint updates and 509 more search-document updates, with the checkpoint rate equivalent to about 60,000 writes/day over that interval. Given the enabled trigger and row parity, its checkpoint-driven writes represent about 81% of that short-window search update count. The candidate must prove a WAL and latency benefit directly. Eleven materialized rows provide very little direct space to reclaim. This path is independent of the provenance tuple optimization in #168 and the relay analytics sort in #166.
  * Add a compatible search read view covering ordinary `search_documents` plus exact relay rows computed from `ingest_checkpoints`. Group by `relay_url`, preserve `count(*)` across filter groups and `max(updated_at)` freshness, and generate the same search vector, aliases and field types. Keep the existing fallback's three branches and shared candidate limits in `internal/store/read/search_documents.go`. Use the same relay rows in both keyset paths of `internal/meili/sync_stream.go`. Current incremental event batches in `sync_api.go` load notes/profiles and do not deliver relay changes. Keep this freshness behavior.
  * In disposable PG, replay 9 guarded relays with 1–3 filter groups, clock ties, repeated progress, reconnect, delete the newest group and delete the final group. Compare the projected row tuples, the full mixed SQL ranking and the Meili rebuild keyset output at every checkpoint. Use old and new readers concurrently. Price committed updates, WAL and ingest tail at the same event mix with the existing paired gates. Retain the checkpoint writes and pin the search fallback latency before considering the migration.
  * Deploy compatible readers first and verify durable search recovery. Only a separate owner-approved catalog change could remove the triggers. Keep the old rows during the rollback period. To restore legacy readers, re-enable both triggers and reconcile relay rows from current checkpoints under the existing bounded migration and recovery procedure before switching back. Restore an exact current checkpoint-derived view of the relay rows. No production migration is part of this tranche.
* **Search fan-out and batch completion.** Three index upserts have distinct read consumers. Use a disposable paired snapshot and tests on `SyncEventsBatch` with repeated same-author winners, advanced profile verification, concurrent re-mark and failure after each index. Before testing any per-index acknowledgement, require idempotent retry of missing groups, preserve fully successful terminal waits and prove the same hot readers under engine loss and restart. Without cross-version durable ownership, one process-local cache must not label a document as already delivered. Settings suppression addresses proven repeated lifecycle tasks. Incremental savings remain unquantified.


### Revised runway and capacity sensitivity

12:48:49 UTC observer. Physical 551.691559 GB, PG 1.987885, Meili 7.666708, retained WAL .452985, scratch zero. Combined committed 11.334593 GB, leaving 43.665407. Budget digest remains `d0cf391a6aca` and the current app/edge rollback pins were both present. A profile-drain hold was visible at a later point check. Keep its ownership and drain semantics.

| Family | Headroom GB | Matched daily growth at 30m / 2h / 6h / 12h | Days at maximum / doubled |
|---|---:|---|---:|
| Expanded tags | .8650 | .1048 / .0552 / .0608 / .0506 | 8.25 / 4.13 |
| Feed and discovery | 1.0512 | .0829 / .0923 / .0722 / .0956 | 11.00 / 5.50 |
| Profiles | 1.3034 | .0630 / .1086 / .0811 / .0707 | 12.00 / 6.00 |
| Meilisearch growth | 2.8127 | .0939 / .1901 / .1502 / .1434 | 14.80 / 7.40 |
| Queue | .9164 | −.0082 / −.0027 / −.0037 / .0025 | >300 / >150 |
| Combined | 43.6654 | 1.6562 / 1.7226 / 1.7729 / 1.8556 | 23.53 / 11.77 |

Keep the 18 Dec funding review and 20 Dec formal review. The higher sampled rates do not fund a new full stress week for three families. If the 18 Dec like-for-like readings still match this case, price a byte-specific seven-day replacement at **1,750,000,000 bytes each for tags, feed/discovery and profiles**, using the previous upward .25 GB rounding rule and existing commitments. The approximate unrounded requirements are 1.602, 1.537 and 1.717 GB. Meili's 2.813 slack funds 2.661 GB at the current sampled upper rate. Combined projected committed allocation after seven doubled days is ~37.31 GB, before incremental operations reserves already sized separately in the worksheet. Check the original 100 GB physical reserve, the measured trailing low, 330 and 55 GB ceilings, peak WAL, scratch, drain and all tighter allowances again at the actual decision. Reprice if any sample differs. No change until owner approval, identity checks, shadow, fail-closed and alert rehearsal. Set a seven-day review timestamp from activation. To abort restore the signed prior budget under a hold and keep intake held if an original cap is crossed. Escalate as soon as projected runway is ≤48h or the approval/install interval becomes unfunded.

**13:24:01 latest matched observer**, 146 reports in the last 12h10m. Free 543.653679 GB, PG 2.016377, Meili 7.669338, retained WAL .536871, scratch zero. Including existing commitments 11.365715 of 55 GB used, **43.634285 GB left**. The 15 metered groups sum to 1.610439 GB, leaving .405938 GB outside the family meters, including system relations. Keep the 12:48 ownership reconciliation as the matched classification point. The alert service last exited successfully at 13:20:19.

| Family | Headroom GB | Matched daily growth MB at 30m / 2h / 6h / 12h | Days at maximum / doubled |
|---|---:|---:|---:|
| Expanded tags | .8642 | 34.02 / 54.26 / 60.37 / 50.80 | 14.31 / 7.16 |
| Feed and discovery | 1.0501 | 46.54 / 80.56 / 71.02 / 90.63 | 11.59 / 5.79 |
| Profiles | 1.3020 | 60.22 / 95.81 / 78.42 / 71.27 | 13.59 / 6.79 |
| Meilisearch growth | 2.8101 | 120.64 / 169.57 / 149.04 / 143.25 | 16.57 / 8.29 |
| Queues | .9136 | 136.87 / 30.11 / 7.20 / 7.49 | 6.67 / 3.34 |
| Combined | 43.6343 | 1,273.11 / 1,588.09 / 1,741.28 / 1,824.31 | 23.92 / 11.96 |

The queue maximum comes from a 30-minute sample spanning rollouts. The 2-hour queue rate gives ~30 days, and the 12-hour rate ~122 days. The more persistent horizon still points to feed and profiles first. Under the refreshed matched rates and the same seven-day doubled methodology, the feed cap would round to 1.50 GB and profiles to 1.75 GB. Tags would fit the existing cap at this sample alone. Treat the larger 12:48 sizing case as adverse sensitivity. Compare the next 2h/6h series and troughs, then price the actual limiting families before the 18 Dec decision. A recurring short queue burst merits investigation and effective depth/drain alerts. A single burst does not establish a higher queue allocation requirement. Preserve all active caps.

Changing only the engine assumption is insufficient. If the entire engine slope ceased at day 90, M central at 1×/1.5×/2× would use 578.1 / 862.3 / 1,146.5 GB at year three. H would use 1,004.8 / 1,502.5 / 2,000.1. This is a counterfactual. It verifies that a lifecycle correction cannot by itself fund mature acquisition. Leave the executable central model intact until co-aged task, index and source growth can be priced separately.

Indexed GitHub source searches found no direct use of `discovery/stats/kinds` in Explorer or SmartFlowSocial. The public route and its OpenAPI documentation remain consumers in their own right. Legacy sums author-days and includes future buckets unless constrained elsewhere. A corrected version needs an explicit calendar basis and coverage state. An exact completed UTC date range can use `COUNT(DISTINCT pubkey)` over `kind_author_daily` between the lower inclusive and upper exclusive dates, starting with 1/7/30 fully observed days. An exact rolling window instead needs timestamped signed contributions or equivalent sub-day evidence with matching look-back and correction boundaries. Day aggregates cannot reconstruct its boundary hours. Keep a versioned opt-in or endpoint and test stale cache, gaps and late arrivals before approval.

### Live usefulness sample

The 12:35–12:50 UTC first-seen slice contained 1,127 stored IDs, 648 already in the supersession queue. The page was below its 2,000 cap. Of 501 kind-10002s, 358 were queued and 143 were current winners. 340 had sightings only outside the configured set, from 24 signers, and 338 were already displaced. Outside-only sightings also covered one of 72 notes and one of 35 reactions. The 72 notes included 23 with a resolved local parent, 518 claims and 387 expanded tags. The 501 lists had 2,004 claims and zero expanded tags. The 364 profiles had 1,456 claims and 26 expanded tags. The 113 contact lists had 547 claims and zero expanded tags. These observations contain useful current proofs and connected content alongside intense replaceable churn. Desk prices must use a later survivor read before counting the entire slice as durable. Require the shadow comparison's matched uptime, exclusive effects and minimum attempts before drawing a configuration conclusion.

At 12:54:44 the next scheduled sweep had 1,960 eligible kind 0/3/10002 losers through a fixed 12:54 cutoff on the preceding day. Five unsaturated windows contained 2,392 source rows, 413 current winners and zero queued exemptions in the inspected cohort. Its oldest eligible source was first seen 12:07:58 on 16 Dec. This was an ordinary in-cycle delay of about 47 minutes. The prior 12:07 pass had completed before it became eligible.

For the same slice a retrospective configured-only comparison would omit 340 relay-list IDs, including two then-current winners, plus one note and one reaction. Ingested versions in that counterfactual would save about 1.8 MB of gross source-linked work at the modeled list price. The raw survivor requirement would be much smaller after the 338 losers drain. Any missed parent and any metadata replacement that arrives later could change the result. This comparison measures a possible omission in one observed cohort. It gives no authority to narrow collection and no steady-state savings credit.

The offline tool in #199 consumes a private, ordered trace with aliased `id`, `author`, `kind`, `receipt_order`, and optional `required`, `existing`, `lookup`, `ambient_root`, `parents`, `targets`, `target_only`, `search_candidate`, `authored_at`, `coordinate`, `follows`, `ambient_state` and `source_bytes`. It returns aggregate loss across stored IDs, current winners, witnesses, connected replies, contributors and search candidates, plus the 0% optional floor. The late exact-lookup fixture checks that a prior omission cannot poison deduplication. Use the same signed proof ordering for event aliases, since arbitrary alias order would change tied winners. Select known obligation inputs privately and state every dependency omission. The tool does not run the live trust gate or reconstruct corrections never observed. Escalate from this experiment to the existing signed-event and Compact PageRank fixtures before any product policy proposal.

At 14:07 the same 12:35–12:50 source slice still held 364 metadata events from 190 signers, 113 contact lists from 58 and 501 relay lists from 165. Compared with the then-current canonical winner for each coordinate, 79 of 189 displaced profiles, one of 98 displaced contacts and 116 of 370 displaced relay lists had identical content and tag arrays. The winning author clock advanced in all 196 same-body comparisons. This is a conservative body-equality check against a later winner, without tag normalization or a comparison to each version's immediate predecessor. It helps price duplicate projection work. These are distinct signatures, and a newer current proof can refresh trust, graph and relay state even with identical content. It gives no authority to discard versions or suppress a winner update.

**Post-release cross-check at 13:25:24.** After roughly eight minutes on the new ingestor, the counters reconciled separately by lane. Configured relays produced 3,308 guarded attempts, 378 inserts, 375 duplicates (343 cached), 2,015 gates, 389 bridged results, 150 census outcomes and one invalid. Registry relays produced 365 attempts, 185 inserts (179 lists, two notes, two comments and two engagements), 161 duplicates and 19 gates. Hydration produced 104 guarded attempts, 62 inserts (58 profiles and four notes), 27 duplicates, 11 gates and four bridged results. The cohort describes attempted processing through intermittent holds. It cannot establish survival, comparative advantage, or a full hydration hit or denial rate. The same worker reported a 150-row startup replaceable purge. A post-release catalog sample showed 305,823,744 table bytes and 128,581,632 index bytes for events. The profile queue had nine actual pending rows at readback and 23,576,576 allocated index bytes. Keep repeated allocations and tuple/filenode witnesses at comparable live populations before assigning either family a reuse credit.

The initial release pooled the two dynamic assignments into one registry lane. That is sufficient for the mix above and insufficient to normalize a relay-to-relay comparison by attempts. [#202](https://github.com/nostrmash/nostrmash/pull/202) adds the required bounded slots and private generation mapping while keeping lane counters and ranking intact. Track same-assignment windows and drop deltas crossing a restart or rotation. The matched observation period starts when those metrics are available. An off-slot result remains unknown.

A separate versioned kind response candidate is `GET /api/v2/discovery/stats/kinds` with `UTC calendar date`, `window_start`, `window_end_exclusive`, `coverage`, `event_count`, `author_days` and nullable `distinct_authors`. Compute event count and author-days from the days of a proven complete interval. Read distinct authors from the deduplicated cohort for that same interval, including all days, with independent coverage checks on stored and census lanes. Uncovered data leaves exact fields absent or null. Measure maximum 30-day CPU, lock and response time under hot ingest. Preserve the v1 envelope and labels. Owner approval is required for the new contract, its scope and any receipt or evidence retention.

**13:08 routine catch-up.** Six unsaturated ten-minute windows through 13:07:57 on the preceding day held 2,986 sources. Before the pass, 2,461 of them were queued kind 0/3/10002 candidates with no measured protection. At 13:07:59 and 13:08:00 the worker deleted 2,000 + 464 in consecutive batches with zero errors. Three extra sources aged into the second batch's moving cutoff. Aggregate DB time was 3.053 s, about 807 deletes/s with synchronous cascades. Wall time was about 3.2 s. The same first-cutoff windows retained 525 events, all 501 prior winners, and zero remaining queued candidates. The oldest candidate had waited almost one hour. No genuine deficit was measured.

**14:26–14:27 refill observation.** The current trust worker recorded 24,106 further recount marks. The profile queue added 24,133 inserts and 24,107 deletes. Its indexes stayed at 23.814 MB while the heap and associated blocks grew from .172 to 2.892 MB as dead rows accumulated. Cluster generated WAL rose 92.62 MB from 14:26:40 to 14:27:12 and retained WAL stayed .436 GB. The trust refresh and unrelated work share that interval. Compare after vacuum before treating it as permanent allocation. At 14:38 the same profile queue had completed roughly another 24.8k insert/delete turnover. Four recorded autovacuums since 14:26 coincided with its heap and associated blocks falling to .115 MB. The index allocation stayed 23.814 MB throughout the latest cycle. This is measured relation-level heap reclamation and a useful index allocation witness. A filesystem or aggregate savings claim requires the independent physical samples. Since 13:25 the canonical relation added 4,748 inserts and 1,578 deletes, with heap and index allocation rising by 3.695 and 2.556 MB. Retention and refill currently support partial reuse in some relations. They do not yet establish stable canonical high-water.

Event and purge-queue deletes each rose 2,464. Relay deletes increased 4,538, tags 28 and recent events 321. Claims and SQL search deletes stayed zero around this pass. Canonical and its indexes grew .459 and .262 MB respectively despite the purge and prior autovacuum. Estimated canonical dead tuples rose from 75 to 2,543. Retained WAL .453→.436 GB while the cluster generated 163.49 MB between 13:05:15 and 13:08:09. The interval included a second ~24.8k profile insert/delete burst, so the WAL delta is cluster turnover. Profile indexes still used 23.58 MB and only six pending rows remained during the later check. Three refill comparisons are pending. Keep the 14:55 scheduled orphan observation and the 18 Dec checks.

**A deployed.** Coolify finished `7214331bd649d6ddcbbb859f6e0480bffbb44735` at 13:09:39 with four app roles and edge healthy, schema 175. API build metrics, Native signed lookup/thread/seen-on, Meili search and Primal signed lookup/EOSE passed. App and edge image prefixes `17d1dd8247b1` and `11beb4d3caa5` were pinned, alongside the prior release. The v1 lease reopened without warnings. The ingestor confirmed seven configured, two dynamic slots, ten attempts/s and one write; worker concurrency remains two. Both probe timers and the persistent alert timer stayed active. Producer metrics at startup attributed **24,605** actual affected queue rows to trusted follower recount, against **22** from discovery rescore in its first capture. The counters include inserts and re-marks. They confirm the dominant producer and do not yet measure unique keys over multiple refreshes. The new cursor wrap counters await the normal orphan pass.

**Profile candidate verified.** Exact hosted database fixtures, CI/race, build and protected/API checks passed for `46284cad6b33a3290edb6f7089e608d69b2cda23` in [#201](https://github.com/nostrmash/nostrmash/pull/201). The focused test covers debt disappearing prematurely and being rediscovered by another recount. Once its authoritative work is allowed to drain, the follower-only header is correct and another recount does not queue it. An in-flight repair is re-marked and an identical unclaimed forced mark retains its timestamp. Keep the candidate isolated pending the production decision.

**B/C deployed.** Coolify finished `931fca74ed466105a20730a4402b4fe584b57255` at 13:12:04, schema 175, four healthy roles and edge. App `71f4510b5e22` and edge `8ec2a3a1d39d` pinned. Native and Primal signed read, EOSE, local thread and Meili search passed. The first outcome capture showed configured insertions for contacts, notes, profiles and relay lists, 18 registry lists plus one registry profile, and four successful new profile insertions in the hydration lane. The cache-only duplicates were correctly attributed to unknown kind. This is a startup sample. Leave ranking unchanged through the matched comparison period. The offline E experiment is in the tree. It has four passing local unit fixtures including lookup after omission, tied witness order, dependent losses and insufficient shadow comparison data.

The hosted replay fixtures reproduced the durable counter behavior. A retransmitted signed loser does not increment the surviving kind and client totals while its application receipts exist. After canonical, job and application receipt expiry, the same signed loser increments both totals again while the current winner remains unchanged. Census expiry allows an old signed event to increment the retained event and author-day totals again. A late relay sighting of an older replaced source can disappear before rollup even when a day marker subsequently exists. Existing reversal, notification replay and first-gain/latest-loss coverage remains in CI. A changed historical or API contract needs a separate owner decision.

**Profile candidate observed live.** At 13:11:59 the first 500 marked profile queue rows contained 492 forced requests with no claimed token, no published stats header and no inputs under the existing projectionless predicate. All 492 had incoming edges. The second release's trust worker counted 24,470 affected recount marks shortly after startup. This establishes that the draft fixture represents a production population. A sorted queue prefix does not estimate its entire size or prove all sampled marks were discarded. Measure duplicate targets over another normal refresh and price the legitimate initial repair wave. A rollout of #201 would preserve work currently eligible for premature deletion and could temporarily increase CPU/WAL or hold admission while those headers are legitimately built. Rehearse a 24k-target mix with current worker settings, the existing pressure guards and concurrency/re-mark assertions. Release and rollback require owner approval for the groomer predicate. Keep retention SQL and force flags unchanged pending that decision.

**13:47 recurring profile wave.** The active trust worker reported 49,144 cumulative affected marks at 13:47:01 and 73,759 at 13:47:33. The 24,615-mark increase coincided with the 13:47:13 trust refresh. The serving worker had just six pending rows, 2,030 successful sweeper items since rollout and only 91 discovery plus 317 event marks. The profile queue's relation counters grew by about 51.9k inserts and 51.9k deletes between the 13:25 and 13:47 samples. Its indexes stayed at 23,576,576 bytes through that turnover. Observe more matched cycles before crediting index reuse. This confirms recurring write turnover and dominant source without identifying individual keys or attributing each row to a particular deletion. The current profile sweeper has one worker, a five-second tick and a ten-item batch, and it drains full batches consecutively. Rehearse #201 at that setting with the real depth and freshness guards. Its 24k initial forced workload cannot be priced from the 2,030 ordinary items.

**Meilisearch 1.56.0 disposable rehearsal.** The pinned image, supported API and exact snapshot restore passed in hosted CI. The filter deleted 384 succeeded document tasks. A separately submitted active update finished successfully and the failed task remained queryable. Restart preserved task history and search results. The same-version snapshot restored the 4,384-document index and the failed record into a fresh database. Refilling the original with 384 updates preserved results and allocated no new task-file blocks. [Hosted log](https://github.com/nostrmash/nostrmash/actions/runs/50057831593/job/154320548387)

| Stage | Tasks | Task file allocated bytes | Engine allocated bytes | Engine used bytes |
|---|---:|---:|---:|---:|
| Before maintenance | 387 | 1,056,768 | 1,372,160 | 1,048,576 |
| After filtered deletion and active task | 5 | 1,142,784 | 3,616,768 | 2,379,776 |
| Fresh database restored from snapshot | 5 | 159,744 | 2,600,960 | 2,379,776 |
| Original after refill | 390 | 1,142,784 | 3,616,768 | 3,190,784 |

Peak sampled fixture allocation across both databases, temporary work and snapshot was 6,475,776 bytes. The active update between the first two samples added 4,000 documents. Compare the equal-index-size after, restored and refill samples for the reuse and reclamation conclusions. Relative to the post-deletion original, the newly restored task file used 983,040 fewer bytes, about 86% in this small fixture. These percentages never apply directly to the production task store. Use measured live used/allocated after protected removal and a same-scope staging snapshot to price production reclamation. For the proposed capped pass use `GET /tasks?statuses=succeeded&types=documentAdditionOrUpdate&beforeFinishedAt=<cutoff>&reverse=true&limit=500`, then `DELETE /tasks` with that exact UID set and the same status, type and cutoff, and poll `GET /tasks/{taskUid}` to terminal success. Deleting a task record does not delete the indexed document. The application stores PostgreSQL sync claims and marks, not Meilisearch task UIDs for indefinite reuse. Verify external audit needs and finish all active waits before approving a production run.

**Search deployed.** Coolify finished `2dfaecc7aed7ca9bbcd88d9c2fd88a83bc661fee` at 13:17:14. App roles, edge and Meili healthy at schema 175. App/edge prefixes `2910c375ad3a` and `a899730c29e4` were pinned alongside `931fca7` and the existing profile/direct/thread recovery pins. The public probes observed a brief HTTP 503 during container replacement, then readiness, Native signed lookup/thread/seen-on, Meili search and Primal signed lookup/EOSE passed. The two immediately prior application rollouts created six settings tasks each. The new one created **zero** by the first check after readiness. This is measured production work avoidance. Production incremental document tasks and durable acknowledgements retained their existing paths. Search allocation savings are unmeasured.

The proposed filter (successful `documentAdditionOrUpdate`, finished >14 days) matched **683,846** historical tasks at 13:17. At the sampled ~16.8k tasks/day and proposed 36k/day upper removal bound, the initial catch-up would take about 36 days. Re-evaluate the exact backlog and current task interval before any approval. The production task store and the existing snapshot were preserved.

### Release handoff

On 17 Dec at 13:19:06 UTC, the prior revision was `2dfaecc7aed7ca9bbcd88d9c2fd88a83bc661fee` on schema 175. Available root bytes were 543,677,448,192. PostgreSQL used 2,012,206,783 bytes, Meili 7,669,133,312 and retained WAL 536,870,912. The preceding observer reported zero scratch. At those PG and Meili values, adding 1,680,000,000 bytes of commitments gives 11.361 GB of the 55 GB transition used and 43.639 GB remaining. This calculation uses the direct measurements and the unchanged commitments. Use the matched 12:48 observer windows above for family rates and refresh them before funding.

The v1 budget digest remains `d0cf391a6aca`. Physical reserve 100 GB, normal durable ceiling 330 GB, combined transition below 55 GB, and incremental Meili allowance 3 GB from 7.509438464 GB with the existing .030 GB drain allowance. Per-family caps in GB remain canonical 6.50, claims 2.50, relay provenance 2.75, follower edges 5.25, graph history 1.75, profiles 1.50, feed/discovery 1.25, and 1.00 for the other metered families. The 10 attempts/s, one shared write slot, two ordinary derivation workers and seven configured plus two dynamic relays remain in force. Profile, exact-ID kind-1 and bounded initial-thread hydration stay enabled with their independent rollback choices. Compact PageRank remains active. Existing SGI, SmartFlowSocial eligibility and historical backfill holds remain in force.

Nine relay checkpoints reported healthy after rollout. The ingestor recorded temporary queue-depth/drain holds for profile statistics and author analytics. By 13:21:38 the lease allowed writes again. The observer log showed no family allocation warnings in that interval. Both observation timers and the persistent alert timer were active. The claims and SQL orphan schedules remained due at 14:58:38 and 14:58:08 respectively. The 14:55 collector, 18 Dec 07:55–09:55 observation and funding review, 18 Dec 09:00 advance alert, 20 Dec 09:00 advisory, and weekly/30/90-day calendar remain documented in the [continuation plan](resource-efficiency-v2-sustainability.md#utc-handoff-calendar). The provider restore limitation remains open. Production retained its existing backup and recovery configuration.

Use the next complete orphan passes to report scanned-versus-removed, wraps and oldest present eligible samples independently for each family. Use three co-aged retention and refill cycles before giving any relation an allowance for physical reuse. Gather at least 14 matched days of shadow relay evidence before proposing a live change. Keep prospective coverage offline. No current evidence justifies changing the replaceable purge or giving the one-time reset any storage savings credit.

**Relay-slot release.** Coolify finished `6c1da523279e297e7e30eab6853f5884f94268b7` at 13:57:08. All four roles, edge and Meili were healthy at schema 175. App and edge image prefixes `95b37602ca56` / `ba50e4db2e55` are pinned alongside `2dfaecc` and the existing scoped hydration recovery images. The API briefly returned 503 during replacement. After readiness, Native and Primal signed reads, local thread, seen-on, EOSE and Meili search passed. The first aggregate verified 611 slot attempts against 611 configured/registry lane attempts, nine assignments, 67 outcome series and an open lease. Search reported zero settings tasks again. This begins the matched relay observation period. Never infer relay superiority from startup counters.

At 14:17:31 the nine assignments remained distinct. The configured lane had 6,660 guarded attempts, 876 inserts and 106 note/comment inserts, against 1,004 attempts, 506 inserts and 21 note/comment inserts in the two registry slots. The registry slots individually recorded 585/419 attempts and 12/9 note or comment insertions. Cumulative guarded handler wall time was 13.47 s configured, 3.66 s registry and .89 s hydration. Worker, downstream and idle waiting costs are separate. One configured slot delivered 501 inserts in 984 attempts and zero notes/comments. These denominators illustrate why raw insert volume is an inadequate usefulness score. Survival, exclusivity, coverage diversity and comparable time on air await the matched comparison. Through this sample the lease allowed writes.

At 13:58:53 UTC the post-release host had 540,891,934,720 available root bytes, PG 2,044,131,007 bytes, Meili 7,671,721,984 bytes (one minute prior), and 536,870,912 retained WAL bytes. The two measurements and the unchanged commitments give 11.396 GB of 55 used, 43.604 GB left. The preceding observer reported zero scratch. At startup, the existing sweep removed 1,578 more replaceable versions. This is operation evidence from a release-triggered invocation. The SQL search and claim orphan schedules survived the release at 14:58:08 and 14:58:38, with all three observation/alert timers active. The 14:55 collector captures the replaceable baseline, so read the worker's orphan scan counters and log independently.

**Profile draft integration.** [Draft #201](https://github.com/nostrmash/nostrmash/pull/201) is current with deployed main at `f7fbdd87cb88f2c9878d0aea36a65ef054792027`. The merge retains producer telemetry after commit alongside conditional queue coalescing. The new hosted fixture seeds a 24,615-target backlog, checks that the groomer preserves forced items while removing an ordinary empty one, drains the first ten and verifies those headers stay out of the next recount. Existing tests cover in-flight re-mark. The fixture starts the drain at production batch size. A full stress drain, resulting queue-hold duration and owner review still precede any production release.

**Hosted validation completed.** Main at `6c1da523279e297e7e30eab6853f5884f94268b7` passed [CI/race](https://github.com/nostrmash/nostrmash/actions/runs/50069323538), build and the Performance Snapshot. The updated profile draft at `f7fbdd87cb88f2c9878d0aea36a65ef054792027` passed [its exact hosted suite](https://github.com/nostrmash/nostrmash/actions/runs/50070157620), build, protected performance and API/WS. The 24,615-target fixture validates queue preservation and the first repair batch in a disposable database. Production release remains approval-gated.


### Scheduled production verification, 17 Dec 14:55–15:00 UTC

**Hourly replaceable pass.** Six unsaturated ten-minute first-seen windows through the fixed 14:57:02 cutoff (preceding day) contained 4,253 sources. The pre-pass classification counted 3,318 eligible losers (1,370 kind 0, 408 kind 3 and 1,540 kind 10002), 895 current winners and 40 other sources. The oldest eligible was first seen 13:57:26 on 16 Dec, about 59m36s behind that cutoff. Ordinary logs recorded 2,000 and 1,322 deletes at 14:57:05.312 and 14:57:07.176, with cutoffs of 14:57:03 and 14:57:05. Four extra sources had crossed the later cutoffs. The two DB calls used **4.030 s** in total, about **824 deletes/s**, and the routine pass finished in about four seconds. The paired fixed windows retained 935 sources, all 895 sampled winners and zero still-eligible losers.

Canonical and queue delete deltas were each 3,322. Cascades recorded 4,738 relay-sighting deletes, 78 expanded-tag deletes and 513 recent-event deletes. Claim and SQL-search delete counters stayed at zero until their independent jobs. Over the same sample the canonical heap and index gained .270 and .279 MB. The purge queue recorded 1,179 new inserts between 14:26:40 and 14:57:23, about 2,303 arrivals/hour in that interval. Database-generated WAL from 14:54:24 to 14:57:23 was 240.64 MB. A concurrent trust refresh produced roughly 24.2k profile inserts and deletes, and other ingestion was running. Retained WAL remained .403 GB. Seven profile repairs and zero pending search syncs were visible at 14:57:37.

**First observed complete orphan passes.** The 14:55 collector started at 14:55:03. Independent worker observations show the ordinary six-hour jobs finished without forcing a run.

| Job | Scanned | Changed | Pages | Elapsed | Summed database time |
|---|---:|---:|---:|---:|---:|
| SQL body trim | 73 | 73 trims | 1 | .033 s | .033 s |
| SQL note orphan scan | 4,908 | 0 deletes | 3 | .282 s | .082 s |
| Applied-statistics orphan scan | 622,075 | 50,940 deletes | 125 | 17.083 s | 4.610 s |

All three scan cursors wrapped. The claims scan completed at 14:58:55 and advanced its next scheduled deadline to 20:58:55. Its elapsed throughput was ~36.4k scanned and ~3.0k removed per second. The bounded oldest sample fell from 1,682/2,000 eligible orphans at 14:54:49 to 0/2,000 at 14:59:19. The same eight key start points fell from 75/2,000 to 0/2,000. The 2,000-note sample stayed free of absent sources. The complete scan and paired samples support normal maintenance; the samples still cannot establish a full ledger distribution by age.

Claims retained 571,546 estimated live tuples after deletion, with 50,940 dead and 179.323 MB allocated across table and indexes versus 178.790 MB before. Recheck after vacuum and a comparable refill for physical reuse. Cluster WAL generation from 14:57:23 to 14:59:38 was 54.90 MB, including the claim and SQL document passes, trust and live work. Retained WAL stayed .403 GB. At readback there were two pending Meilisearch syncs, oldest .44 s, and 15 profile repairs. The lease was open at 14:59:58. The existing replaceable purge should stay in place. The scheduled scan cost and paired samples do not meet D's change trigger.

**Latest operating stock.** The 14:59:32 observer measured 543.716 GB available, PostgreSQL 2.094454 GB, Meilisearch 7.676850 GB, retained WAL .402653 GB and zero scratch. At 14:59:58 direct filesystem readback was 543.713 GB and the engine allocation matched. With 1.680 GB committed aside from those stores, **11.451305 GB of 55 GB used, 43.548695 GB left**. The Meili incremental allowance had 2.802588 GB left including its existing drain reservation. The v1 identity remained `d0cf391a6aca`. Use the 14:54:31 matched four-window rates below; time spans were 30m, 2h, 6h and 12h.

| Family | Headroom at matched sample GB | Allocation trend MB/day (30m / 2h / 6h / 12h) | Days at maximum / doubled |
|---|---:|---:|---:|
| Expanded tags | .8610 | 33.64 / 46.53 / 50.18 / 52.97 | 16.25 / 8.13 |
| Feed and discovery | 1.0468 | 38.34 / 51.81 / 69.89 / 79.85 | 13.11 / 6.55 |
| Profiles | 1.2991 | 46.16 / 49.08 / 70.18 / 68.31 | 18.51 / 9.26 |
| Queue | .9163 | 4.69 / 1.27 / −10.10 / −.51 | 195 / 98 |
| Meilisearch incremental | 2.8039 | 80.78 / 104.02 / 139.43 / 139.85 | 20.05 / 10.02 |
| Combined | 43.5554 | 1,114.34 / 1,260.23 / 1,556.94 / 1,721.98 | 25.29 / 12.65 |

On this sample only, among the three previously identified candidate increases, feed needs a seven-day doubled requirement of 1.118 GB against 1.047 GB left. A time-limited 1.50 GB total family cap would fund that case after rounding. Refresh the actual rates and funded envelope before the 18 Dec decision. Use the higher earlier case as a sensitivity. At 15:00 all application roles, edge and Meili were healthy and origin readiness confirmed the exact revision. A local public readiness retry returned HTTP 200 after intermittent connection timeouts. The host-origin public probe received a CDN challenge. The full public signed-event, thread, search and Primal EOSE smoke then passed again on the same release. The funding and independent recovery checks remain on the existing calendar.

## 17 December continuation tranche

### Active policy and matched stock

At 15:39:46 UTC the live observer reported 543.524811 GB available, 2.136930 GB
PostgreSQL, 7.679414 GB Meilisearch, .503316 GB retained WAL and zero scratch.
With the existing 1.680 GB commitments, 11.496344 GB of 55 GB was committed
and 43.503656 GB remained. Meili's 7.509438 GB baseline and .030 GB drain
reservation leave 2.800024 GB of its 3 GB incremental allowance. Policy v1
hash is `d0cf391a6aca43412d6d908a482ba9cce70ba739c1817c3b38a2579c7b8c627f`.
The physical reserve is 100 GB and normal durable ceiling is 330 GB. Service
configuration still uses 10 shared attempts/s, one write slot, two ordinary
workers and seven configured plus two dynamic relays.

| Family | Ceiling, GB | Allocation trend, MB/day at 30m / 2h / 6h / 12h | Headroom, GB | Highest sample runway / doubled |
|---|---:|---|---:|---:|
| Graph edges | 5.25 | 401.94 / 340.21 / 256.40 / 251.02 | 4.480881 | 11.15 / 5.57 days |
| Expanded tags | 1 | 84.45 / 56.21 / 53.34 / 55.94 | .858598 | 10.17 / 5.08 days |
| Profiles | 1.50 | 52.00 / 50.15 / 69.99 / 66.56 | 1.297253 | 18.54 / 9.27 days |
| Feed and discovery | 1.25 | 66.86 / 64.82 / 72.24 / 75.89 | 1.044143 | 13.76 / 6.88 days |
| Queues | 1 | -14.08 / -31.77 / .29 / -.72 | .916427 | Allocation essentially flat over 6/12 hours |
| Meili incremental | 3 | 93.06 / 105.24 / 137.40 / 134.67 | 2.800024 | 20.38 / 10.19 days |
| Combined | 55 | 1450.98 / 1418.07 / 1565.61 / 1684.90 | 43.503656 | 25.82 / 12.91 days |

The nearest pre-existing samples were used for each window. Rates include
live operations and reusable allocation. They are planning sensitivities.
A graph-edge slope warning was visible while the lease was open. A transient
author-analytics drain hold cleared. The transition alert service returned
success at 15:40:03 and its persistent timer remained armed. The separately
installed legacy storage/reply-check unit has exit status 1 because its relay
probe calls a helper in the old `nostrmash_ops` schema. The V2 observer and
transition alert have independent success signals. Check the ownership of
that legacy unit before retiring or adapting it. No operational change was
made to it.

If this four-window peak repeats on 18 Dec, seven doubled days would require
5.627160 GB graph-edge growth, 1.182300 GB tag growth and 1.062460 GB
feed/discovery growth. With commitments that is approximately 6.396279,
1.323702 and 1.268317 GB total family allocations. A single seven-day proposal
would round the caps to **6,500,000,000**, **1,500,000,000** and
**1,500,000,000 bytes** respectively. Profiles and Meili fund this instance
of the stress case, before substituting the measured profile rehearsal
increment. Aggregate committed use would be about 35.1 GB based on doubled
matched aggregate growth. Reprice the peak allocation, WAL, scratch and
drain against the full approved envelope at the scheduled review. Retain the
existing budget if fresh inputs fund the horizon. If a replacement is needed,
seek one time-limited decision, expire after seven days from activation,
apply only after the existing shadow and denial tests, and restore the
signed prior identity under a hold if rollback is required. Escalate at 48
hours of runway or an unfunded install window.

### Profile repair validation inputs

A read-only recount-shaped probe found 23,293 missing headers at 15:39 UTC
with 78,468 qualifying graph edges. Trusted degree p50/p95/p99/max was
1/12/34/109. A second sample found 23,296 targets, 78,474 qualifying edges
and 83,684 total edges. The updated full-cohort fixture uses that degree
distribution and additional untrusted edges with 24,615 targets. It runs the
production sweeper with one worker, five-second polling and batches of ten.
The observer policy consumes the sampled depth and age, including the low-water
recovery state. The concurrent event read measures the DB component of
foreground latency. The protected API and WS gates cover the separate
application workload. Worker interruption is exercised with a new loop and an expired claim
token. Reclaimed and abandoned claims both appear in the sampled history.

### Meilisearch operator preflight

The production engine reported v1.56.0 with no published host port. Filtered
enumeration found an exact eligible first page of 500 successful July 29
document addition/update tasks, across documents (160), notes (195) and
profiles (145). The application waits on task IDs in process; durable retry
reconstructs from SQL marks after restart. Current code search revealed no
durable task-ID dependency in these paths. External recovery or retry use
still needs positive owner or operator inventory evidence. November's
3,090,678,815-byte archive predates the current search generation. The
archive exists and the historical snapshot task succeeded. A bounded archive
header check did not establish its internal version or prove recoverability
of the current generation. No production task was removed.

The operator draft verifies the installed version, cutoff, exact UID list,
search task state and server deletion outcome, and keeps a locked durable
attempt record. A lost response stops submission pending reconciliation.
The proposed recurring lifecycle uses at most 500 verified IDs per
operation and three submissions in a rolling hour. Stop if health or
freshness dips, a maintenance or deploy overlaps, the recovery generation
becomes stale or the exact deletion outcome is uncertain. Retain selected
count, cutoff, digest, completion UID and selected index counts for audit.
At 16,800 new tasks/day and 36,000 maximum deletions/day, excess retirement
is possible if measured successful throughput remains higher than arrivals.
Keep the recurring scheduler disabled until the single production pilot,
same-version recovery evidence and one policy activation approval. Treat
logical deletion and page reuse as separate observations. The budget
continues to charge the full physical files.

### Analytics and replay review boundaries

The v1 Native route emits summed daily unique authors as `unique_authors`.
Its documented wire behavior remains in place. The v2 draft uses complete
UTC dates with an exclusive end at midnight, separately reports stored and
census evidence and exposes exact union membership only as observed distinct
authors when it reconciles with daily author memberships. The current schema
has no positive proof of complete coverage across both lanes. The route
remains unregistered. Retained raw evidence and a daily marker cannot prove
unseen events, closed interval membership or completeness. Explorer and
SmartFlowSocial consumers can remain on existing contracts. Any consumer
migration requires launch evidence and an explicit opt-in while existing clients retain the v1 fields. The API fixture includes expiry, repeated and late authors,
unreconciled lanes and a large 30-day window.

The SQL candidate applies a 35-day application-time floor only to orphaned
`kind_activity` and `event_attribute_daily` receipts. Normal claim cleanup
can still run on the original schedule. The candidate is never called by the
production job. This is a bounded replay guard for mutable observed windows.
It cannot prove lifetime uniqueness after the floor expires. Retained
population and reversible counters continue to follow canonical state and its
existing reversals. Creator attribution keeps its separate 90/120-day
supporting evidence. Census has its own event-ID receipt and expiry clock;
`seen_day` is the event UTC date. The stored-event candidate has no effect on
census re-entry. Never substitute first observation or membership from either
lane for all-time unique acquisition.

A closed period needs lane-by-lane completeness proof and a durable
finalization record before evidence is compacted. Keep aggregate counts and
their coverage through closure. Define whether a late item can reopen a
funded exact period or remains recorded as an unapplied late observation.
Keep missing evidence explicitly partial forever unless recovered exactly.
Reject a fixed lifespan for all receipts, probabilistic suppression, and
any deployment that mutates a closed historical bucket with an event whose
exact first effect cannot be established. The exact compact fixture compares
32-byte IDs plus projection identifiers and expiry with the existing text
representation. It is a storage price and key-parity test. Persistent
representation, historical contract and retention activation require
separate review.

### Stronger live retention and intake observations

The 13:57 release-start pass removed 1,578 canonical versions. The next
routine pass at 14:57 removed 2,000 and then 1,322 in separate batches, with
no reported catch-up or failure. The first cutoff was 14:57:03 on the previous
UTC date and the last deletion was reported at 14:57:07, about four seconds
from the first cutoff clock. This is a useful larger complete drain alongside
the prior six-hour claims pass. It supports keeping the existing maintenance
path. Verify matched eligibility before claiming a mature throughput ceiling.

At 15:38 the claims heap was 77,053,952 bytes and indexes 103,284,736 bytes.
The next bounded read several minutes later found the same heap and
103,448,576 bytes of indexes. Claims had no estimated dead rows after
15:00 autovacuum, with 50,940 cumulative deletes and 637,222 inserts. This
supports heap reuse over a short refill with another .164 MB of index
allocation. Canonical heap also stayed at 123,813,888 bytes while indexes grew
from 135,176,192 to 135,462,912 bytes. The repair queue indexes were unchanged
at 23,814,144 bytes during that comparison. Cumulative pre-fix repair queue
turnover reached 1,910,686 inserted and 1,960,534 deleted rows. The larger
matched observations remain necessary for durable attribution.

All nine slot series were active. The current ingestor process had 36,594
recorded slot attempts since rollout. It recorded 3,411 inserted relay lists,
620 inserted contact lists, 534 inserted notes, 49 inserted comments and 311
inserted engagements. The note lane also reported 2,184 bridged, 3,461 gated
and six duplicate outcomes. Outcomes are keepers, secondary paths or refusals
as labelled by the live metric. They are separate from post-derivation
survival and coverage. In a separate bounded 25-minute database sample there
were 695 retained kind-10002 events, with 508 queued superseded and 187 current
winners. Of 496 kind-0 events, 235 were queued and 261 current winners.
The same sample held 152 kind-1 events, 138 kind-3 events and 50 reactions.
This shows the cost of replaceable churn and some valuable fresh content.
Current winner counts do not measure semantic change. Slot totals start at
rollout and surviving source rows have a different denominator. Per-relay
exclusivity and complete conversation coverage still need matched windows.
The live ordering and acquisition scope stay in effect.

The 15:48 UTC engine readback had **740,898 tasks**, of which **683,962**
met the approved task status, type and 14-day age filters. From the 11:56
sample the increase was 2,439, or about 15.1k/day across this short window.
At that rate and the proposed ceiling, catching up these old records takes
roughly 33 days of uninterrupted capacity. At the previous 16.8k/day input
the calculation is roughly 36 days. Apply an overlap and load discount
before relying on either interval. Physical database size was 4,589,461,504
bytes and reported used size 4,568,956,928 bytes. The engine served 5,057
generic documents, 4,826 notes and 16,486 profiles. The separate on-disk
snapshot still accounts for 3.091 GB. SQL held 27,507 search document inserts
and 175,712 updates on the relation's cumulative clock, against 128,118
checkpoint updates. The counters have multiple producers. The paired
checkpoint fixture isolates trigger writes. [Task deletion API](https://www.meilisearch.com/docs/reference/api/async-task-management/delete-tasks)

The 30,000-pair disposable receipt comparison measured 8,585,216 bytes
for text keys and 5,324,800 for compact exact keys, including an expiry
index. That is about 286 and 177 bytes per pair in the controlled fixture.
For each assumed rate of additional eligible carry-forward pairs, the
incremental 35-day footprint is as follows.

| Additional pairs/day | Bounded pairs | Text, GB | Compact, GB | Both representations, GB |
|---:|---:|---:|---:|---:|
| 25,000 | 875,000 | .250 | .155 | .406 |
| 70,000 | 2,450,000 | .701 | .435 | 1.136 |
| 160,000 | 5,600,000 | 1.603 | .994 | 2.597 |

These are sensitivities over eligible missing-source pairs. The 50,940
orphan deletes from the six-hour pass covered all projections and cannot
be assigned to these two. Allow separate maintenance WAL, vacuum and
allocation margin before deciding. Existing text receipt retention is the
smallest isolated change. The compact side-table alternative needs
transactional dual recording in the same commit, proof of coverage from a
known start, byte-exact reconciliation at the read boundary, ageing and
recovery checks before paying migration coexistence. Leave text authoritative
during rollback. Avoid backfilling expired observations from surviving events.
For a provider-independent recoverability decision, verify that both the
coverage record and its supporting exact keys are recoverable as one generation.

Explorer loads the v1 kind endpoint through
`frontend/lib/api/endpoints/surfaces.ts` on its activity page and labels the
field as authors in `frontend/components/stats/kind-family-list.tsx`.
Migration needs a deliberate author-days label and a distinct observed count
with coverage. SmartFlowSocial main at
`bbd13262a212391a3b89fe208879edc1d70ba32b` uses user summaries for follower
history and author/event endpoints for creator analytics in the reviewed
integration. It has no dependency on this proposed v2 route. Public Native
v1 remains the wire-compatibility commitment.

**Matched 15:57 routine retention pass.** Using the same preceding-day
15:57 cutoff, the 15:52:58 indexed prefix contained 1,972 eligible rows
and 28 still protected by residence. The eligible sample comprised
1,081 kind-10002, 548 kind-0 and 343 kind-3 versions. The oldest
kind-10002 source was 12,238 seconds past its residence frontier. This
clock measures source eligibility age. Actual time spent in the queue
depends on when each version was superseded. The 15:57 worker removed
2,000 and then 1,487 events at 15:57:05 and 15:57:07, with no error or
catch-up reported. The same bounded prefix at 15:57:20 had zero eligible
rows and 2,000 residence-protected rows. This resolved the observed
prefix debt in an ordinary cycle. The complete population still needs
the scheduled cohort comparisons.

Table counters recorded 3,487 event and queue deletes, 4,778 relay
provenance deletes, 67 tag deletes and 5,258 follower-edge deletes.
Canonical and claims heap allocations stayed at 123,813,888 and
77,053,952 bytes. Their indexes grew by 204,800 and 172,032 bytes.
Claim and SQL search deletes stayed unchanged through this replaceable
pass; their scheduled cleanup is separate. Cluster WAL generation was
284,987,032 bytes across the 262-second observation, including the trust
refresh, profile work and live ingest. Attribute it to the whole window.
The last measured retained WAL was .503316 GB at 15:39.

The same 262-second window had 269 checkpoint updates and 333 SQL search
document updates. Migration 36's checkpoint trigger rewrites one relay
row on each checkpoint update when the projection exists. This relation
counter supports the isolated fixture's importance. It captures other
writers too. About one checkpoint update per second would be ~85k relay
document updates/day at a comparable rate. Any WAL avoidance calculated
from the paired fixture remains a sensitivity rather than production savings.

**Matched slot shadow, 15:55:27–15:57:25.** All nine assignments matched.
Across 957 attempts, the counters added 13 inserted notes, seven
engagements, 102 relay lists and 22 profiles. Slots 3, 8 and 9 accounted for
93 relay lists and two notes. Slot 6 contributed three notes and three
engagements from 122 attempts. This short interval straddles a normal
retention and trust cycle. Freshness obligations, unseen overlapping
sightings, provenance and connected conversation survival need longer
comparisons before an ordering decision. Keep all existing relay slots.

**#201 full drain and foreground gate.** Hosted rehearsal at `443e77f`
completed 24,615 repairs in 141.406 seconds with all authoritative follower
and trusted counts matching. The queue emptied after worker interruption,
restart and concurrent graph/recount changes. Two additional recounts
left zero pending repairs. Postgres cgroup used 74.573 CPU seconds across
the hosted measurement, which includes fixture preparation and control
reads. The repair generated 45,201,768 WAL bytes, added 7,667,712 header
bytes, 3,530,752 discovery/graph bytes and 5,226,496 queue bytes. It first
reopened the queue-only admission model at 140.405 seconds, with all
other resource checks held healthy in the model. The first, lower-fan-out
run took 309.586 seconds because one interrupted claim aged to its
lease boundary. Replaying all four observer sampling phases gives a
152–156-second initial hold and one additional 60-second age hold before
all work completed. These observations are separate interruption cases.

The header allocation measured with short synthetic keys is a lower
price for serving pubkeys. A conservative production planning charge
uses ~34 MB across about 42k existing header rows, or ~20 MB for 24,615
additional headers, doubled to 40 MB for variance and churn. Apply another
15 MB for the measured discovery/graph allocations with margin and
20 MB temporary queue allocation. The initial repair's 45.2 MB generated
WAL is not retained WAL. At four times that generation within one cohort,
keep at least 181 MB of separate WAL headroom above the measured quiet
stock before authorizing a release. The capped profile and queue families
and the 55 GB envelope can fund these increments on the observed stock.
The observer charges standalone discovery/graph tables through the total
PostgreSQL limit, rather than the named feed/discovery family.

At the weighted head, exact repository-wide CI, protected performance,
build and WS/API checks passed. In the loaded direct database sample,
p95 was 406 μs versus 429 μs idle, and p99 rose from 449 to 740 μs.
The idle sample had 49 observations. The weighted result exceeds the
shared relative p99 tolerance on this initial read probe. The combined
deployment is held for a paired check with at least 500 measured requests
per route in each control phase, using actual Native event and profile
reads before, during and after the wide repair. Apply the same 1.05× p95
and 1.10× p99 acceptance criteria. A prepared paced candidate gives
consecutive full batches at least 85 ms between starts while preserving
every pending obligation and the current queue clocks and guards. Use it
only if the ordinary schedule remains blocked, and validate both latency
and total drain with the same full-cohort fixture. A coalescence-only
candidate preserves safe re-marking and can ship independently after
exact hosted checks. [Weighted run](https://github.com/nostrmash/nostrmash/actions/runs/50091303138)

**Meili disposable pilots and cadence result.** The hosted v1.56.0 exercise
removed 384 finished synthetic document tasks while preserving the separately
observed pending task and a failed task. A restart and same-version isolated
snapshot import retained search hits and failure metadata. After refill, the
bounded exact-UID operator removed 385 eligible fixture tasks, including one
previously busy addition. Search parity held. Logical used bytes fell from
3,223,552 to 2,437,120 across the exact batch while task file allocation
stayed **1,196,032 bytes**. The combined fixture, backup and restore peak
was 6,643,712 allocated bytes. These small fixtures demonstrate API behavior
and existing page reuse potential. The production 4.5 GB task file and
current independent restore costs require live-generation evidence.

The anonymous mark trace contained 30 profile marks and three note marks.
The 20-second profile-only trial used four instead of six profile tasks
(.133 versus .200 tasks/document), with the same three note tasks and
identical note dispatch times. Full 40-mark batches dispatched immediately
and the disposable restart/retry cases kept the latest mark. Meili CPU
fell from 91.8 ms to 78.9 ms and fixture allocation from .598 to .582 MB.
Actual Meili task completion p95 rose from 138 to 191 ms and search p95
was 1.52 versus 1.56 ms. Across all sampled phase offsets, simulated
mark-to-dispatch p95/p99 rose from 9/9 to 18/19 seconds. The 20-second
production search age guard leaves inadequate budget for task completion,
retries, scheduling jitter and SQL work. **Reject a 20-second cadence** and
keep the current note and profile workflow. The sample can miss marks
consumed between observation ticks. It supports the freshness decision
without claiming a sustained production task rate reduction.
[Hosted search lifecycle test](https://github.com/nostrmash/nostrmash/actions/runs/50091540047)

**Initial relay search benchmark.** The first successful ABBA comparison,
with nine active relay URLs and a small mixed search corpus, changed
materialized updates from 900 to zero per pass. Mean WAL was 373,752 versus
124,520 bytes per 900 checkpoint changes (−67%). PG cgroup CPU fell from
180.8 to 86.0 ms mean. The two control and two candidate write p95s were
300/278 and 153/158 μs. Fallback p95 was 659/414 and 897/501 μs, too
variable and sparse to accept a migration. Exact mixed ranking, concurrent
reader behavior and real Meilisearch rebuild results agreed in the fixture.
At the measured production checkpoint rate, that WAL delta would equate
to approximately 23 MB/day generated WAL if the effect carried over.
That is an operating write reduction, with little direct durable
allocation benefit. The full-corpus replay and changed-group rollback
additions are in the latest draft. [Initial paired run](https://github.com/nostrmash/nostrmash/actions/runs/50091540047)

**Relay search cutover price and boundaries.** The disposable reader projects
relay title, alias, identity tokens, popularity, freshness and text vector from
checkpoint rows. `internal/store/read/search_documents.go` serves the
mixed SQL fallback and `internal/meili/sync_stream.go` serves the generic
full rebuild. Incremental note/profile loading in `internal/meili/sync_load.go`
uses hashtag and identity rows only. Hashtag signals and the SQL orphan scan
have independent predicates. `internal/api/admin_status.go` also reports
whole-table row count and the physical projection's `MAX(updated_at)`.
Its materialization clock differs from relay checkpoint freshness. Keep
that distinction in the existing operator response and verify the full
SQL rebuild in `RebuildSearchDocuments` as part of any writer cutover.

A future reviewed migration can install the view first with a ≤150 ms DDL
lock wait and retain both legacy triggers. Use a single snapshot to verify
projected rows, stable tie behavior, mixed ranking and keyset pagination.
Switch all serving fallback and rebuild readers together under the same
compatible release before disabling either trigger. Preserve the legacy
branch while rolling out and retain its rows through the rollback window.
Before handing reads back to an old release, re-enable both triggers and
reconcile the union of current checkpoint relay URLs and legacy relay
document IDs in one bounded transaction. This handles disappeared URL
groups and newly active URLs. Refuse cutover on any output discrepancy,
task retries that lose groups or materially worse fallback tails. The view
itself has no relation copy or rewrite. Price the simultaneous legacy
projection and any approved rollback or Meili rebuild before dispatch.
Production triggers, rows and schema remain in service during this tranche.

**Populated relay search decision.** With 27,000 mixed search rows, control
WAL averaged 520,852 bytes per 900 checkpoint updates and the candidate
147,752 bytes (−72%). The candidate still generated zero relay document
updates and reduced the checkpoint write p95 from 249–272 to 154–165 μs.
The mixed pass increased PostgreSQL CPU from 1.203–1.223 to
1.318–1.373 seconds. Fallback p95 rose from 37.7–37.8 to 43.7–45.0 ms.
The populated fallback misses the 1.05× p95 ceiling, with an absolute
cost of about 6–7 ms. Keep production triggers and readers in service.
Revisit only if the write benefit becomes operationally material and a
checkpoint-backed query avoids the measured fallback penalty. The latest
disposable rollback case reconciles both disappeared legacy groups and
new active groups. No cutover approval is requested for this result.
[Populated benchmark](https://github.com/nostrmash/nostrmash/actions/runs/50093860815)

The repeated disposable Meili run confirmed the same 9/9 versus
18/19-second dispatch tails, with task completion p95 varying by runner.
The exact deletion reduced reported used bytes by .840 MB while task
files again stayed fixed at 1,196,032 allocated bytes. The latest PR
passed its full hosted suite. The provider console required a fresh
authenticated session. Provider backup inventory and current-generation
restore proof remain unavailable. Continue to hold the one live pilot.

**Historical analytics exact-head result.** The draft at `d307567`
passed build, protected performance, WS/API, coverage and race checks.
The 30-day fixture reconciled 240,000 author memberships across eight
kinds in 284 ms in its disposable database. The test excluded the current
date, deduplicated repeated authors across dates and exposed only exact
observed membership with incomplete lane coverage. Signed replay and the
candidate receipt boundary both passed. The result is a measured maximum
window fixture, with production route registration gated on reliable
coverage evidence. [Exact hosted run](https://github.com/nostrmash/nostrmash/actions/runs/50093852447)

**Corrected #201 release gate.** At `0c17784` the real Native reads
recorded event p95/p99 of 1,462/2,035 μs under repair, compared with
means of 1,353/1,658 μs at baseline. Profile reads recorded 552/982 μs
against 627/675 μs baseline. The hosted run's shell reported success
because `tee` masked the benchmark's failed Go exit status. Inspection
of the raw logs caught the discrepancy before merge. The gate now
propagates the status and the combined PR is back in draft.
[Exact unpaced rehearsal](https://github.com/nostrmash/nostrmash/actions/runs/50095710739)

The same run drained all 24,615 targets in 168.570 seconds, generated
44,455,416 WAL bytes and allocated 7,675,904 header bytes, 3,538,944
discovery/graph bytes and 5,226,496 queue bytes. The cgroup reported
101.18 CPU seconds including preparation and controls. The oldest
pending mark peaked at 167.569 seconds and 4-second observer replay
showed a 168–172-second hold. Exact values and restart behavior support
funding. The foreground tail remains the release gate.

[#205](https://github.com/nostrmash/nostrmash/pull/205) at `d819170`
is the independent coalescence release path. It preserves the forced
intent, mutates re-marked claimed rows, leaves repeated unclaimed forced
marks untouched and keeps committed producer telemetry. The remaining
groomer change is in [#201](https://github.com/nostrmash/nostrmash/pull/201)
and the [paced branch](https://github.com/nostrmash/nostrmash/pull/206).
The paced test uses identical acceptance limits and 85 ms minimum spacing
between consecutive ten-item batch starts. This allows up to 117
repairs/s with the current one worker. Pure spacing would add about
209 seconds for all 24,615 items before start and interruption costs.
Any release requires total measurements, full outstanding-state
reconciliation and foreground gates on the exact candidate.

**Accepted paced rehearsal and merge.** [#206](https://github.com/nostrmash/nostrmash/pull/206)
head `b81249bde96370a8d052a47514036eafd5f82050` passed the corrected full
rehearsal, repository checks and race suite, build, protected performance
and WS/API comparison. Its full 24,615-target drain took 221.433 seconds
and generated 45,553,696 WAL bytes. The sample added 7,675,904 header bytes,
3,538,944 discovery/graph bytes and 5,226,496 bytes of queue allocation on
the disposable database. Oldest queued age reached 220.433 seconds. The
4-second queue observer replay held 220–224 seconds across four phase
offsets. PostgreSQL cgroup used 76.699 CPU seconds including setup and
controls. Worker restart, a concurrent graph update and re-mark, ordinary
grooming, authoritative result parity and two post-drain recounts passed.

| Native route | Control p95 / p99 | During repair p95 / p99 |
|---|---:|---:|
| Exact event | 1.454 / 1.825 ms | 1.312 / 1.735 ms |
| Profile | .800 / 1.002 ms | .724 / .983 ms |

The combined fixed candidate applies the groomer and coalescence changes
from #201. The separate #205 candidate also passed its exact checks and
was held to allow one combined rollout. The unpaced #201 head remains a
draft because the corrected gate reproduced the latency failure. #206
merged at 16:51:07 UTC as `9e14012356abed87c97d3b6b308353d8e08ca5f0`.
The merge tree exactly matches the tested head and contains no migrations.
The previous app and edge pins were independently confirmed. The
pre-release 16:45:09 sample had 543.478 GB available, .470 GB retained WAL,
zero scratch and 1.295 GB plus .917 GB of unspent profile and queue allowance.
This funds the conservative repair-wave charge. Public Native lookup,
provenance, thread, note search and Primal WS passed during rollout.
[Exact paced CI](https://github.com/nostrmash/nostrmash/actions/runs/50101118717)

**Live acceptance at 16:59 UTC.** Coolify automatically rolled out the merge
at 16:52 UTC. API, worker, ingestor, trust worker, edge and Meilisearch all
reported healthy. All four application role markers reported
`9e14012356abed87c97d3b6b308353d8e08ca5f0`. Schema audit remained at 175.
Image pins now retain app `fd85524d1d01a2503ee51f117f02bb42fb3eba368feebabb8b1eb58675533255`
and edge `988a67944f1094857b569134b975193776bd49587f498cfe9b0cce22bdd03528`
with `v2-rollback-9e14012` aliases and retain the prior `6c1da52` pair.
The serving worker kept two ordinary derivation workers. Live ingest
retained 10 shared attempts/s, one writer and nine active slots. Persistent
profile, event and thread settings and the Compact PageRank and SGI holds
were preserved by the epoch deploy configuration.

The startup trust refresh completed at 16:52:12.925 UTC. The producer
recorded 24,464 affected marks and the first sample saw 24,177 forced
obligations still queued. The worker finished the wave at about 80–84
repairs/s. The profile-depth hold started at 16:52:16. At 16:56:14
it transitioned to the existing age hold. The lease opened at 16:57:21
after **305 seconds** of profile-related closure, longer than the hosted
220–224-second estimate. One 16-second ordinary profile/drain hold at
16:58 also cleared. At 16:57:26, 24,496 successful items had been
recorded. The counters include work already pending at rollout.
The 512-row rebuilt follower-only profile sample matched all authoritative
incoming, outgoing and trusted follower values. Public Native/Primal
probes passed during the rollout.

From 16:49:28 to 16:58:22, the live relation stock rose by 16,244,736
bytes in profile headers, 7,340,032 in graph stats, 8,192 in discovery
stats and 2,801,664 in the repair queue. The wave added roughly **23.6
MB** of profile and graph results and remained within its funding charge.
Queue counters advanced by 25,386 inserts and 25,390 deletes across that
window. Cluster WAL generation was 397,726,168 bytes including startup
retention, the trust refresh, repair and other writers. Retained WAL
was .470 GB at both endpoints. Wider intervals cannot attribute all these
bytes to repair. Startup retention removed 2,920 canonical versions in
two batches. The 18 Dec observation and transition alert remained armed.

**Consecutive trust refreshes and matched live comparison.** The next
scheduled trust snapshot completed at 17:22:14 UTC after the successful
16:52 startup snapshot. It reported 32,837 rows. The trusted recount
producer remained at 24,464 cumulative marks through 17:27:11 UTC.
The prior production refresh increased that producer by 23,448. The
new refresh therefore added zero recount marks. It still did other
legitimate work. Discovery rescore marked 49 between the bracketing
reads and other producers were active. The live sample briefly held
180 forced and 20 ordinary items. The profile depth hold lasted about
eight seconds and the last read had seven pending, zero forced and a
42.7-second oldest mark. The independent graph sample was again 512/512
for incoming, outgoing and trusted counts. Worker successes advanced
from 26,351 to 26,927 over the bracketing interval. Ordinary work took
place during the interval.

| Matched approximately 29-minute window | Queue inserts | Queue updates | Queue deletes | Total queue writes | Cluster WAL generated |
|---|---:|---:|---:|---:|---:|
| 16:20:44–16:49:28, before the fix | 55,764 | 3,745 | 55,756 | 115,265 | 978,646,240 B |
| 16:58:22–17:27:11, after initial drain | 4,466 | 2,414 | 4,466 | 11,346 | 874,691,872 B |

Observed repair queue writes fell about 90%. Cluster-generated WAL
was about 11% lower across these two windows. The measured windows
included other concurrent workloads. Retained WAL was .470 GB at the
post-drain endpoints, and the repair queue allocation returned to
24,076,288 bytes versus 24,035,328 before rollout. Continue observation
for steadier allocation and WAL attribution before booking durable
savings. The healthy public Native and Primal probes repeated after the
routine refresh. [Main CI](https://github.com/nostrmash/nostrmash/actions/runs/50106168727)

**Final funding readback.** At 17:25:21 UTC physical free space was
541.310358 GB, PG 2.229254 GB, Meili 7.689183 GB, retained WAL .469762 GB
and scratch zero. Including existing commitments, **11.598437 GB of
55 GB** was committed and **43.401563 GB** remained. Meili headroom
was 2.790255 GB. Policy v1 still matches `d0cf391a6aca`. The current
transition alert reported success and the 18 Dec 07:55 observation
timer remained armed. The lease was open at 17:26:23.

The raw 30-minute profiles slope was 407.98 MB/day because its initial
sample was taken during the bulk repair. Measure that family again from
the post-drain stock. It rose from 101,605,376 to 102,965,248 bytes
between 17:00:12 and 17:25:21, or approximately 77.91 MB/day. Feed and
discovery grew from 111,132,672 to 113,033,216 bytes in that interval.
At 108.89 MB/day and 1.036967 GB headroom it has about 9.52 normal or
4.76 doubled days. Expanded tags had .855026 GB left and 15.39 normal
or 7.69 doubled days at the highest matched rate. Graph-edge headroom
was 4.469396 GB, profiles 1.277035 GB and queues .916279 GB. Queue
growth remained flat or negative over the longer paired windows.
The transient raw profile extrapolation merits checking sooner if
another wave occurs. The next scheduled 18 Dec measure can distinguish
any recurrence from the one-time materialization.

Keep present caps through the 18 Dec check. If the measured feed rate
persists, seven doubled days require about 1.5244 GB of incremental
feed allocation. The existing 100 MB commitment stays reserved. Round
the approximately 1.7374 GB required total to exactly
**1,750,000,000 bytes** for feed and discovery only, subject to refreshed
measurements covering the entire approved interval. This case funds the
current commitment and about 12.6 MB additional variance above the
estimated requirement. Reprice if costs exceed that margin. The
matched aggregate doubled estimate including current commitments is about
34.28 GB before separately reserved operations. Keep all other limits.
Review seven days after activation and roll back to the signed prior
budget under an admission hold if needed. The 18 Dec 09:00 advance
review and 20 Dec 09:00 UTC advisory remain the decision points.

## 17 December operational checkpoint

These are 17 Dec 2026 measurements. The scheduled 18 Dec observation
and advance-alert review are due at 07:55–09:55 and 09:00 UTC,
respectively. The collector timer was armed. The periodic transition
alert service last succeeded at 18:00:03 UTC on 17 Dec. Read the next
day's delivery result separately. The 20 Dec 09:00 UTC advisory stays
on the calendar.

### Scheduled profile and retention work

Production and main share release
`9e14012356abed87c97d3b6b308353d8e08ca5f0`, schema 175. The third
consecutive trust refresh completed at 17:52:14 UTC, with 33,014 rows
in 1.841 seconds. The trusted follower recount counter rose from
24,464 to 24,477. The earlier unfixed comparison added 23,448. The
aggregate counter cannot assign a cause to each of the 13 new marks.
At 18:02:06 UTC, 88 items were pending, two were forced, the oldest
was 154.18 seconds old and zero exceeded the existing 240-second
threshold. Worker successes reached 31,766, up from 26,927 at the
17:27 check. The admission lease was open after the short pressure
holds cleared. All 512 sampled graph profiles matched authoritative
incoming, outgoing and trusted follower counts. Use the same producer,
age and parity checks after the scheduled window. These measurements
show that the earlier recount burst stayed absent through the third
refresh and ordinary processing continued.

The normal replaceable-event purge ran at 17:52:13–15 UTC. It removed
3,338 versions in two batches of 2,000 and 1,338. No maintenance run
was forced. For 18 Dec, report completed passes, newly eligible
and remaining debt, oldest eligible age, protected and missing rows,
and bounded orphan-scan results where present. Compare co-aged heap
and index allocation after refill before crediting physical reuse.

### Active funding and conditional decision

| 17 Dec 18:00:31 UTC | Bytes |
|---|---:|
| Current physical free | 541,282,373,632 |
| Comparable trailing physical low | 537,185,468,416 |
| PostgreSQL | 2,257,065,663 |
| Meilisearch | 7,692,447,744 |
| PostgreSQL retained WAL | 452,984,832 |
| Visible PostgreSQL scratch | 0 |
| Combined PG and Meili including 1,680,000,000 in commitments | 11,629,513,407 |
| Remaining from 55,000,000,000 combined | 43,370,486,593 |
| Remaining Meili increment after existing drain | 2,786,990,720 |
| Feed and discovery physical allocation | 115,048,448 |
| Feed and discovery including 100,000,000 commitment | 215,048,448 |
| Feed and discovery remaining under active cap | 1,034,951,552 |

Active policy v1 SHA-256 is
`d0cf391a6aca43412d6d908a482ba9cce70ba739c1817c3b38a2579c7b8c627f`.
The 100 GB physical reserve, 330 GB normal durable ceiling, 55 GB
transition ceiling and 3 GB Meili increase over the original
7,509,438,464-byte baseline stay in place. Family caps in bytes are
6,500,000,000 canonical, 2,500,000,000 claims, 2,750,000,000 relay,
5,250,000,000 graph edges, 1,750,000,000 graph history,
1,500,000,000 profiles and 1,250,000,000 feed/discovery. Graph lists,
tags, hashtags, URLs, references, queues, historical projections and
SQL search are each at 1,000,000,000. Meili's 30,000,000-byte drain,
all other commitments, workload guards and SGI holds stay in place.
Intake remains ten shared attempts per second with one write slot, two
ordinary workers and seven configured plus two dynamic relays.

Matched 30-minute, two-hour, six-hour and twelve-hour feed growth was
91.14, 93.97, 77.40 and 72.79 MB/day. At the maximum observed rate,
the existing cap gives about 11.01 normal or 5.51 doubled days.
The seven-day doubled allocation plus present commitment would require
approximately 1.531 GB, leaving about 219 MB below 1.750 GB. This is
a preflight before the scheduled funding review. The live policy is
unchanged. All 17 observer unit tests and the isolated feed-only
checks passed, including denial at 1,750,000,000 bytes, the 75%
warning, expiry warning and exact prior-policy denial after rollback.
The future live shadows, lease and alert delivery still need verification.

At the 18 Dec decision use fresh comparable growth for every family,
the lower comparable physical low, separate deployment, recovery,
WAL, scratch and drain provisions, and the documented 40.74 GB
aggregate adverse-growth floor or higher measured stress. Require the
current 330 GB and 55 GB ceilings and Meili increment to fund the
interval with commitments. If the present feed cap funds it, keep
v1. If only a higher feed cap is needed, the approved replacement is
exactly 1,750,000,000 bytes for seven days, after the operational
checks in the [execution record](resource-efficiency-v2-execution.md#operational-checkpoint-17-dec).
If any necessary funding test fails, record exact required bytes, the
limiting family or guard, remaining runway and latest safe decision time.

### Search pilot recovery and retry evidence

Live Meilisearch was healthy at 1.56.0 and had 741,946 task records with
zero enqueued or processing at the sample. The service had no published
host port or public proxy route. Key inventory found four built-in keys
and no custom keys. Application retries wait on pending UIDs in process
and use durable SQL re-marking for recovery. Independent confirmation
covering external and operator clients with built-in admin or master
access remains outstanding.

The 1 Nov snapshot was mounted read-only and restored on the existing
host with the exact installed image in an isolated network namespace,
with CPU and memory bounded. Readiness took about 40 seconds. The
restored store used 8,980,713,472 bytes and exposed 640,494 historical
task records. The same eligible sorted set of 500 old successful
document-addition/update tasks was present in the archive and live API.
The witness SHA-256 of the compact JSON array plus newline was
`9684d8d4929bdccfb5b412c156fbe4e0acfb4968ce94640521d096a38265540b`.
The pilot operator's canonical JSON digest must be computed separately
from the fresh exact candidate set. The November generation predates
the current searchable corpus.

The isolated logical export of this older generation was stopped at
12,411,076,608 allocated bytes combined with the restored store.
Temporary task and batch streams alone reached about 2.413 GB.
An archive file existed at interruption. A complete export, import
and search synchronization catch-up were unverified. Only the private
rehearsal container and staging were removed. The original November
snapshot remained unchanged at 3,090,678,815 bytes and live search
remained healthy. No live export or task removal was submitted.
The version-pinned snapshot implementation targets the incumbent
`data.ms.snapshot` under the current configuration. Protect that file.
A supported logical dump uses a separate archive but also serializes
tasks and batches through temporary files. [Installed-version snapshot mechanism](https://github.com/meilisearch/meilisearch/blob/v1.56.0/crates/index-scheduler/src/scheduler/process_snapshot_creation.rs),
[installed-version dump mechanism](https://github.com/meilisearch/meilisearch/blob/v1.56.0/crates/index-scheduler/src/scheduler/process_dump_creation.rs)

**Pilot held.** Obtain either independently verified current recovery
coverage or a separately protected current-generation artifact with
the same engine and a funded capture and isolated restore rehearsal.
Verify index identity, settings, document and scoped task parity,
then replay to the current SQL synchronization watermark and confirm
search and durable retry. Before any live capture require an explicit
peak allowance for completed capture, restore and abort, a supported
safe interruption procedure and healthy shared resources. Separately
verify that external or operator retries do not depend on these old
UIDs through a complete client inventory or owner attestation.
Repeat the bounded UID eligibility, synchronization and conflict checks
immediately before any authorized pilot. Preserve the November snapshot
and all indexed documents.

## Durable architecture implementation, 17 Dec

The [durable architecture specification](resource-efficiency-v2-durable-architecture.md) remains the contract. Structural changes are staged on separate branches for reviewed cutovers. The forecast remains the published sensitivity. Refit after verified aged allocation, refill and longitudinal state growth.

### Operating stock and scheduled review

The 19:05 UTC observer reported PostgreSQL **2,297,444,031 B**, Meilisearch **7,695,998,976 B**, root available **541,245,444,096 B**, retained WAL **402,653,184 B**, visible scratch zero. Including 1.680 GB existing commitments, **11.673443007 GB** is committed against 55 GB. Unspent growth headroom under 55 GB is **43.326556993 GB**, or **2.586556993 GB** after charging the documented 40.74 GB adverse week. The engine allows **2.783439488 GB** more, including its 30 MB drain charge. Physical low, recovery, WAL and scratch reserves are priced as before. Direct catalog read verified schema 175. API, ingestor, worker and trust worker were healthy and shared release image `fd85524d1d01` for `9e14012356abed87c97d3b6b308353d8e08ca5f0`.

Policy v1 still hashes to `d0cf391a6aca43412d6d908a482ba9cce70ba739c1817c3b38a2579c7b8c627f`. A fresh observer heartbeat allowed intake. Ten shared attempts/s, one write slot, two ordinary workers, seven configured and two dynamic relays remain in force. The 100 GB physical reserve, 330 GB normal ceiling, 55 GB combined cap and 3 GB incremental Meili allowance are in force. The alert service exited successfully at 19:00:05 UTC. The 18 Dec observation begins 07:55 UTC. The 09:00 UTC advance notice and 20 Dec advisory remain due.

| Family | Committed GB | Matched daily growth MB, 12 h / 6 h / 2 h | Doubled runway at 2 h rate | Seven-day bound at maximum matched slope |
|---|---:|---|---:|---:|
| Feed and discovery | .217203 | 71.71 / 71.91 / 67.14 | 7.69 d | 1.224 GB against 1.25 GB |
| Expanded tags | .148693 | 57.08 / 53.31 / 52.85 | 8.05 d | .948 GB against 1.00 GB |
| Edges | .796120 | 235.24 / 230.34 / 214.35 | 10.39 d | 4.089 GB against 5.25 GB |
| Profiles | .227266 | 100.89 / 121.39 / 63.67 | 10.00 d | 1.927 GB against 1.50 GB |
| Queues | .083770 | −1.70 / .43 / 2.24 | 204 d | .115 GB against 1.00 GB |
| Meilisearch live allocation | 7.695999 | 131.65 / 113.01 / 100.55 | 13.84 d | 9.539 GB against 10.479 GB after reserving drain |

Two-hour combined stock growth was ~1.084 GB/day, six-hour ~1.307 and 12-hour ~1.529. Six-hour profile growth includes the initial correction drain. At the two-hour rate the seven-day doubled profile requirement is ~1.119 GB. If the measured six-hour maximum persists in a fully post-repair window, profiles would need about **1.927 GB**, subject to refresh and separate approval. The previous feed-only replacement does not address this. Feed's current matched bound fits the existing cap with ~26 MB to spare. Refresh all families after the scheduled observation and apply the existing funding, recovery and alert criteria.

The ordinary 18:52 pass removed 2,000 + 1,409 versions. The two completion messages spanned ~2.91 s. The last complete orphan scan and its heap/index reuse limits are recorded above. The new purge count does not establish a scan denominator, overdue cohort age, or physical reuse.

### Search evidence and remaining restore boundary

At ~19:03 UTC Meilisearch 1.56.0 returned 742,439 tasks, high UID 742,438 and no enqueued or processing work. At 19:04:43 UTC two bounded GETs preserved **16 failed/canceled and 47 lifecycle receipts**, 57 unique after overlap, as a root-only 17,698-byte redacted artifact on the existing host. Capture included index create/delete, cancellation and November snapshot receipts. Success-only settings history is excluded from that receipt artifact. Successful settings can be inspected separately and current index settings can be checked against their SQL-side desired definitions. The capture preserves receipt evidence through the scheduler's automatic deletion, while same-host failure remains a separate recovery risk.

The [recovery exporter](https://github.com/nostrmash/nostrmash/pull/210) repeats this bounded inventory with failsafe publishing. It checks engine version, UID and cursor continuity and a stable task high-water read. Run it from the search network namespace with supplied read-capable credentials and a new protected output path. Keep the existing private artifact and its digest available to operators. If more than 2,000 receipts match a protected filter, stop and price an independently repeatable capture.

The November generation is the proved restore for the previously matched historical UID set. SQL-backed rebuild can regenerate supported current search documents, but pending-only SQL queues cannot recover all acknowledged post-snapshot changes including deletions, and rebuilding cannot regenerate original Meili task IDs. First obtain provider inventory and an independently restorable current generation, including an explicit search + SQL cut. Alternatively price one isolated same-version capture and restore against the original baseline and the still-live November copy. The provisional 26 GB rehearsal exceeds the measured funded margin. The remaining independent prerequisite is positive evidence from operator and external clients with built-in admin/master access that no retry depends on the selected UIDs. Keep the pilot held. The automatic cleanup threshold remains about 15–17 days away at the earlier observed flow.

The smallest recoverability rehearsal has two separately priced inputs. First reproduce serving documents and desired settings in an empty same-version instance using `FullSync` against an **isolated SQL restore** at a documented cut. It keyset-streams the current eligible notes, profiles and SQL search documents and can prune acknowledged pending rows in its source database. Keep it away from serving PostgreSQL and serving Meili. Reconcile all documents and tombstones at the cut, then prove newer changes through a complete change set or a coordinated paused cut. Second recover task identity from a verified independent generation. The November archive can witness previously selected IDs, while its scope cannot prove newer task recovery. Meili 1.56.0's dump iterates the entire task and batch stores before its index stream and includes API keys. A small SQL-derived serving generation is a credible search recovery target. It does not replace the required current-generation task restore proof under this mandate. [Application rebuild](https://github.com/nostrmash/nostrmash/blob/9126db4baa987d14b972311b4e5fc17df6962fcc/internal/meili/sync_api.go#L362) · [Installed dump implementation](https://github.com/meilisearch/meilisearch/blob/v1.56.0/crates/index-scheduler/src/scheduler/process_dump_creation.rs)

### Implemented packages and cutover status

| Package | Repository evidence | Remaining release decision |
|---|---|---|
| H · history and calendar | [#207](https://github.com/nostrmash/nostrmash/pull/207) stages schema 176. It records stored obligations with canonical admission + job, uses one exact identity across stored/census lanes, keeps independent kind and attribute application, and version-checks open-day corrections. The existing worker cadence preopens dates and closes at most one date per tick. Bounded retirement follows a sealed frontier and is disabled by default. Disposable authority writes the compatible public totals, with the old date counters frozen. The opt-in v2 uses bounded asynchronous snapshots, existing cache storage, three exact calendar windows, versioned response snapshots and explicit unknown coverage for legacy inputs. | Staged only. The authority flag requires a fresh UTC cohort and one coordinated writer fence, including older executables and cleaners. Prove restored frontier and rollback under actual configuration. Verify admission-scope coverage and conflicts independently before any complete-state publication. Calendar currently exposes reconciled retained cardinalities, with observed/complete distinct counts null. Reprice the duplicate shadow work at 1×/2× and validate paired active-mode gates. If binary shares fail, retain the protocol and compare text on the same fixtures. |
| G · graph | [#209](https://github.com/nostrmash/nostrmash/pull/209) stages schema 177, signed proofs and direct incoming order, reverse and source indexes. Statement transition mirrors keep the existing write side effects as the only authority. Existing contact-list projection passes the real 3,400-target signed replacement test. The staged Native reader uses separately bounded seeks for the tie and strict pair branches. Compact PageRank decodes raw binary once per distinct node and preserves scores and ordering on checked weighted and uniform cases. Resumable signer copy uses the same coordinate lock as the writer. | Staged only. Verify legacy carrier/witness and audience consumers at the shared cut and exercise invalidation and real recovery with concurrent changes. Measure a production-shaped hot-hub cohort with active shadow writes, restart/device-cold reads and five paired runs. Keep deployment and relation retirement decisions separate. |
| P · ranking | [#208](https://github.com/nostrmash/nostrmash/pull/208) adds partial index build/verify, age-bounded rotation, Native and Primal reader floor guards, specialized-path fallback and mixed-generation checks. Reader floor selection is permitted only from the six verified definitions. Legacy ranking tables, note history and hourly detail stay intact. | Build only in a funded approved index window. Finish production-shaped concurrent build and foreground tail measurements. Switch readers with the reviewed floor. Old indexes and historical paths remain part of rollback. No hourly retirement. |
| S · search | [#210](https://github.com/nostrmash/nostrmash/pull/210) adds the redacted GET-only exporter. It passed required checks and merged as `9126db4baa987d14b972311b4e5fc17df6962fcc`. The host receipt capture and its limits are above. | Pilot held pending independent current-generation recovery and old-UID retry inventory. Existing November and serving volumes remain authoritative. |
| Explorer · v1 label | [#60](https://github.com/nostrmash/nostrmash-web/pull/60) merged as `e8b5ee6bb213c578e96615851a9112e9d69a00bc`. The [release workflow](https://github.com/nostrmash/nostrmash-web/actions/runs/50134218851) built, tested, deployed and passed release health. Direct public GET on the activity page returned the deployed author-days label and explanation. | The independent scheduled edge check failed with corroborated Cloudflare 403 challenges on sitemap and backend API probes from hosted networks. This is recorded as a production monitor failure. The UI-only release left the existing wire format intact and did not alter edge rules. |

**Combined application verification.** The disposable [PostgreSQL 18.7 run](https://github.com/nostrmash/nostrmash/actions/runs/50136412344) at `746b2116fccf0f5c4251d6b640feecd9de57057f` passed new scope, shadow and authority fixtures, retry after evidence expiry, existing v1 wire checks, Native/Primal parity with both generations, 8,192-source mid-tie pagination, cascade/rollback and real Compact PageRank checks. The integrated calendar query processed 7.2M exact memberships in **3.739 s first / 3.651 s warm**. Its 8-second total, 1.2-second per statement, 16 MB configured scratch and pool capacity checks remained active. This measures a small number of runs on the hosted runner, with the source likely warm after seeding. Total distinct cardinality and conservative coverage matched the oracle.

The one-proof-per-edge burst fixture used 10,469,376 B text versus 5,668,864 B binary edges + 2,441,216 B proofs, a **22.5% isolated allocation reduction** including proof storage. This measures fresh allocations. At 18:50 observed production had an estimated **288,780 live edges**, allocated **445,145,088 B**, and 1,455 current contact lists. The feasibility price of 732 B per binary edge plus 337 B per proof gives ~211.9 MB additional modeled data, before catch-up. Keep the 350 MB shadow and 700 MB raw generated-WAL planning provision, alongside the 445.1 MB legacy relation and all recovery commitments. At 5k edges/s that is a raw copy floor of ~58 seconds before signer lock overhead, retries, proof and cursor validation. The current rate sensitivity for state and history stays in the model with zero production savings from these candidates.

### Staging commands and rollback boundaries

* H. Use a disposable scope with the same epoch for both canonical and census writers. Run the signed replay, expired-receipt, correction, missing-lane and worker interruption checks in one DB. The shadow has separate facts and the normal public writers continue. For a live transition the reviewed UTC boundary must have clean public totals, precreated date rows and an independently priced dual-write interval. Once public authority has seen that boundary, restore a writer that reads the frontier. If the policy cannot be restored, freeze historical writes and use the exact restored coverage. A rollback to a legacy unconditional incrementer is unsafe.
* G. Enable the mirror only in the approved disposable target. Run `cmd/binary-graph-stage -signers 16` repeatedly, supplying `-after` from the last committed output. Recopy the last signer when the acknowledgement is ambiguous. Verify both-direction edge set, source proofs and current contact-list winners under one snapshot, including sources born during the copy. Read candidates while scheduling real replacement churn. Stage reader adoption before changing dependency bindings. Keeping the original writer, side effects and relation is the rollback boundary.
* P. In a disposable or specifically approved index window run `cmd/discovery-rank-indexes -build -floor YYYY-MM-DD` on the intended database. Verify all six definitions again without `-build`, and roll out the printed `NOSTRMASH_DISCOVERY_RANK_FLOOR_UTC` setting under the release guard. Compare stock including both generations and invalid index residue. At age 91 days `-rotate-from CURRENT_FLOOR` selects the same successor day on every retry until adoption, with that day 60 dates later. Missing, invalid and overdue generations stop publication. If the window is missed, retain the old readers and indexes and prepare a verified fresh floor. Unsetting the floor restores the original query shape. Keep legacy definitions and any required rollback generation until separately authorized.

### Post-release and exact-head verification

The read-only exporter release reached all four healthy NostrMash roles at **`9126db4baa987d14b972311b4e5fc17df6962fcc`, schema 175**, with app image `104bbc781fa9`. Meilisearch was healthy. The tested previous app and edge pins `v2-rollback-9e14012` were both present. The lease reported allow at 19:30:07 and the alert service exited successfully at 19:30:19. The active transition digest remains `d0cf391a6aca`. At 19:30:22 physical free bytes were **538,846,461,952**, PG **2,318,497,471**, search **7,698,522,112** and retained WAL **402,653,184**. The aggregate committed was **11,697,019,583 B**. Headroom is 43,302,980,417 B before growth, 2,562,980,417 B after the seven-day stress floor, and 2,780,916,352 B in the separate Meili allowance after drain. Treat the 19:28 startup sweep's 2,114 removals as release-triggered. The preceding 3,409-removal sweep is the routine comparator.

At 20:06:41 UTC physical free bytes were **539,627,520,000**, PostgreSQL **2,364,937,919 B**, search **7,702,257,664 B**, and retained WAL **402,653,184 B**. This commits **11,747,195,583 B** including the same 1.680 GB, leaving **43,252,804,417 B** under the combined limit or **2,512,804,417 B** after the adverse week. Meili headroom after drain was **2,777,180,800 B**. The lease allowed intake at 20:06:37 and the alert exited successfully at 20:00:04. Reprice from a comparable cohort on 18 Dec. This single stock pair is sensitive to deployment and retention timing.

The [100,000-edge combined restart rehearsal](https://github.com/nostrmash/nostrmash/actions/runs/50138094064) verified identical real Native pages from inside a single timestamp group. Five alternating pairs restarted the disposable PostgreSQL service and evicted the runner's Linux page cache. Median first-page times were **24.38 ms legacy / 22.62 ms binary**. Ranges were **19.05–26.25 ms / 20.16–24.16 ms**. One binary arm was 5.11 ms slower. This does not resolve device-layer caching or the production p95/p99 gate. The same run passed the actual generic language rank-index seek and the hourly guard fixture that distinguishes old zero-valued hours and inconsistent legacy weekdays. The 7.2M-row calendar runs across the two cited rehearsals ranged from 3.65 to 4.65 s.

Generated retention models for H and G pass `sqlc diff` with the pinned v1.31.1 generator. The earlier G run failed solely at this generated-schema check after its race suite. H had an earlier Go checksum-service stream failure and was retried through normal hosted CI. For P, one protected run flagged `BenchmarkDeriveEventReferences` at 1,094 ns/op against the historical gate of 985.25 ns/op. Latest baseline was 1,060 ns/op. The failed run is retained. The change to that head adds an hourly test and does not change the protected benchmark path. Repeat the required gate without changing its threshold.

The [rerun at the same P head](https://github.com/nostrmash/nostrmash/actions/runs/50137873006) passed protected benchmarks with the existing thresholds. H's subsequent lint failure flagged wording in the partial-restore test comment. The corrected comment changes no behavior. The [combined correctness run](https://github.com/nostrmash/nostrmash/actions/runs/50139305938) passed the partial-restore test and generated-model inputs before the later witness extension.

**Graph write price during coexistence.** The [signed replacement workload](https://github.com/nostrmash/nostrmash/actions/runs/50139664626) ran five alternating pairs through canonical insert, replaceable winner selection and contact-list derivation. Each arm ran eight 640-edge lists with a rotating quarter and incremental stats enabled. Median elapsed time per eight lists was **528.03 ms legacy / 810.43 ms mirrored**, about **+35.3 ms per replacement** and +53.5% for this workload. Median generated WAL was **11,448,312 B / 16,485,128 B**, about **+629,602 B per replacement** and +44%. Both arms retained exact live membership. The mirror added 2,719,744 B of physical binary relation and proofs alongside 4,464,640 B legacy. This prices coexistence, while final binary-only integrated write amplification and sustained allocation remain unmeasured. Use the actual signed-list size and replacement rate to fund a shadow window. Require foreground tails and resource gates to pass on that window before enabling a mirror. If synchronous mirror work fails, keep the old authority and rehearse a bounded, transactionally re-marked signer copy before considering an alternative migration. Preserve one authoritative SGI side-effect stream.

The [latest complete combined run](https://github.com/nostrmash/nostrmash/actions/runs/50140083730) at `4fba2c5bfe7c73458d10662b0046651d29e96c8a` confirmed matching legacy and binary witness verdicts across changed, corrupt and deleted source cases, exact catalog/reader parity and the partial-restore fence. Its 7.2M-row calendar runs took 5.60 s and 5.56 s within the eight-second budget. A second five-pair graph replacement run took median **891.49 ms / 1,291.82 ms** per eight lists, confirming approximately **+50 ms per replacement** on that runner. Median generated WAL confirmed **11.45 / 16.50 MB**. Keep the high pair in the migration sensitivity.

| Branch head | Exact evidence and scope |
|---|---|
| H `18bb01c78f52e462f37def6ff1f1284df62f87e6` | [#207](https://github.com/nostrmash/nostrmash/pull/207) includes the generated models, partial-restore test, isolated calendar pool, and server-capped reader role support. |
| G `5841d7ce6d8408aaff70f15e9a6a74089fcb0df8` | [#209](https://github.com/nostrmash/nostrmash/pull/209) includes the direct signed-witness read and generated schema types used in the combined rehearsal. |
| P `293fbe2f55c97ab4101b5eb6715759c51d592703` | [#208](https://github.com/nostrmash/nostrmash/pull/208) includes the generic seek and old zero-hour fixture from the combined rehearsal. |
| S `b118a46087e51f66f4946a30639e2926a7d63611` | [#210](https://github.com/nostrmash/nostrmash/pull/210) passed [PR checks](https://github.com/nostrmash/nostrmash/actions/runs/50134166508), merged as `9126db4baa987d14b972311b4e5fc17df6962fcc` and deployed as verified above. |
| Explorer `6b5211bb5cb8df848a7c2461b9e255d9e96be0d0` | [#60](https://github.com/nostrmash/nostrmash-web/pull/60) merged as `e8b5ee6bb213c578e96615851a9112e9d69a00bc` and deployed. The independent edge-monitor failure is recorded above. |

Repository-wide validation passed at the [final H head](https://github.com/nostrmash/nostrmash/actions/runs/50146492447), the exact [G head](https://github.com/nostrmash/nostrmash/actions/runs/50140045458), the exact [P head](https://github.com/nostrmash/nostrmash/actions/runs/50137873075) and [deployed main](https://github.com/nostrmash/nostrmash/actions/runs/50138261862). The final H head also passed the [protected performance and API/WS load gates](https://github.com/nostrmash/nostrmash/actions/runs/50146492467), [standalone migrator](https://github.com/nostrmash/nostrmash/actions/runs/50146492449) and [artifact build](https://github.com/nostrmash/nostrmash/actions/runs/50146492476). Its [protocol](https://github.com/nostrmash/nostrmash/actions/runs/50140199854) and [isolated-pool predecessor](https://github.com/nostrmash/nostrmash/actions/runs/50145142743) passed their repository-wide runs separately.

H isolates the v2 refresh on one connection taken from the API's existing PostgreSQL budget. Activation requires `API_KIND_CALENDAR_ENABLED=true` and discovery caching, verifies at least three remaining foreground slots, and keeps the foreground pressure, time and scratch checks. Default is off. The [combined hosted rehearsal](https://github.com/nostrmash/nostrmash/actions/runs/50145427847) ran the isolated pool at 7.2M memberships in 5.00/4.87 s. The two-lane test ran three rotating repetitions of 128 stored plus 128 census observations each. All modes preserved 256 events and 16 author-days. Legacy, shadow and authority median elapsed times were **610.0/762.4/558.3 ms**, generated WAL **1.756/2.014/1.914 MB**, and fresh affected allocation **540,672/786,432/679,936 B**. One authority WAL sample was **17.453 MB**. This uses the inactive installed schema as control, with no aged refill, foreground percentile or production throughput evidence. It screens admission/effect cost with and without dual work, with no savings credit.

The production preflight found 12 API sessions on one role. Its serving-database scratch default is **64 MiB** and the role lacks permission to set `temp_file_limit`. The updated H head `18bb01c78f52e462f37def6ff1f1284df62f87e6` can accept a verified server cap at or below 16 MiB and optionally take only the credentials for a scoped role from `API_KIND_CALENDAR_DATABASE_URL`. It keeps the serving address, TLS and connection budget. Its [exact-head CI](https://github.com/nostrmash/nostrmash/actions/runs/50146492447) covers the restricted 16/64 MiB branches. Before activation, provision a reviewed least-privilege role with a server-set limit and SELECT on `kind_activity_daily` and `kind_author_daily`, store it through the existing secret mechanism and test both denial on 64 MiB and foreground tails. Leave the existing runtime role's 64 MiB policy and parameter permissions alone. Keep v1 untouched and label incomplete lane evidence.

The [next combined hosted run](https://github.com/nostrmash/nostrmash/actions/runs/50146586996) at `47ab670c30e7ff2f9b135821ce706366f0fbdeaa` accepted the restricted 16 MiB role, rejected the restricted 64 MiB role, and processed the mature calendar fixture in **3.24 s first / 3.19 s warm**. Five rotating runs on the same small concurrency workload added a text-encoded exact-key control under the same ownership, day locking and reversal contract. Legacy / shadow / binary authority / text authority took **321.4 / 405.9 / 340.0 / 327.1 ms**, generated **1.787 / 2.047 / 1.909 / 1.952 MB** WAL, and allocated **540,672 / 786,432 / 679,936 / 720,896 B** of affected fresh relations at the medians. All 20 fixture cases matched the public event counts and author-days. Keep both controls for the aged run. This sample establishes the extra cost of shadowing and the small initial difference between exact encodings. It provides no basis to select a representation for production or waive the write gate.

The [combined recovery run](https://github.com/nostrmash/nostrmash/actions/runs/50147149872) at `40dfa5586f34b22228dd9b03f6ded700de5a9e8f` forced a signer-copy lock timeout with no partial rows, recovered alongside a real signed replacement, accepted another new winner on the legacy path with mirroring off, and reseeded the correct signed proof and membership. Calendar cap checks and the 7.2M-row refresh passed again at **5.55 / 5.47 s**. This tests live changes through one interrupted shadow and a rollback to the legacy path. The binary-only writer, actual cutover generation, hot-hub foreground tails and wider SGI consumer invalidation still require qualification.

The existing Codex heartbeat for the 18 Dec decision remains active at 10:05 UTC after the observation window. Check all families in the matched cohort before proposing any cap change. The 20 Dec advisory remains due.


### Product lifecycle first implementation tranche

The [tranche ledger](lifecycle/first-tranche.md) records independent application candidates, gate regressions, repeatable pressure and actor-shadow tooling, all-family funding and H/G/P/S isolated tests. It supersedes the older feed-only conditional execution suggestion for the 18 December review. The live cap stays unchanged pending the scheduled matched measurements and a consolidated decision. The [rolling-window sensitivity](lifecycle/continuously-refreshed.md) prices the distinct current-state, independent history and recovery obligations. No production savings credit or retention activation.

### 18 December configurable lifecycle qualification

The [authenticated preflight](lifecycle/first-tranche.md#18-december-authenticated-preflight-and-implementation) confirmed production `9126db4`, schema 175. In the 07:26 UTC post-release matched comparison, store, engine and commitments reached 12.320 GB. Headroom after 40.74 GB adverse-week draw was 1.940 GB. Physical availability was 570.619 GB. Fifteen family readings show expanded-tag and feed/discovery exposures. Profiles fit its cap on this cut. The scheduled window and alert verification remain due. The earlier rollback image tags were absent from the current host inventory. The current release, allocation budgets and recovery authority are unchanged.

The versioned policy resolver and active-baseline capability read are [#215](https://github.com/nostrmash/nostrmash/pull/215). The read-only indexed kind-1 evaluation and role preview pin are [#216](https://github.com/nostrmash/nostrmash/pull/216). [#214](https://github.com/nostrmash/nostrmash/pull/214) qualifies the bounded transactional deletion candidate offline. [#217](https://github.com/nostrmash/nostrmash/pull/217) removes one unused relay read per applicable nongroup surface projection. These and the prior #211–213 remain independently staged. No application merge, deployment, policy cutover, storage savings or expiry occurred.

Rechecked isolated H seal, calendar and fence-related parity, G mirror and deep-page qualification, P rotation and the S evidence exporter. Authenticated Meilisearch task count was 749,832. Existing S task preservation and restore gates, H closure authority and G binary-only and production SGI parity gates remain. [Package evidence](lifecycle/first-tranche.md#18-december-authenticated-preflight-and-implementation)

Separate source advance `97b5de8` adds offline query tests and documentation. At 07:30 UTC all four deployed roles reported `97b5de8` and healthy after Coolify rolled it out. The internal API reported ready, schema 175 remained current and admission held for post-restart author-analytics pressure. The combined candidate tree passed focused integration with the new source base. The lifecycle PRs remained open and staged.

### 18 December release and rollback continuation

Coolify's 00:00:05 UTC forced cleanup log identifies the actual removal of the earlier app and edge rollback tags. [The archive workflow](https://github.com/nostrmash/nostrmash/pull/218) recovers the exact image pair and private Compose settings outside Docker-managed storage. Hosted cold restore verifies both image IDs after removal and retrieves app and edge readiness on schema 175. [The authoritative release and funding record](lifecycle/first-tranche.md#18-december-release-and-rollback-continuation) records current exact-source qualification, runtime trigger behavior, authenticated host checks and the scheduled all-family evidence.

[#219](https://github.com/nostrmash/nostrmash/pull/219) applies all five modes and finite or unlimited ordinary history to disposable PostgreSQL. Normal worker and scoped repair dispatch share the generation for optional surfaces. Kind-1 rehearsal protects known ancestor, creator, signed, enforcement and pending dependencies, and fences old durable re-entry. No serving role constructs its authority. Two bounded production shadow cohorts add 198 observed IDs, 321 capped observations and 919 capped effect receipts with no production suppression or estimated abuse prevalence. [Sample and limits](lifecycle/first-tranche.md#18-december-release-and-rollback-continuation)

The authenticated 18 December window completed with 24 matched observations over all 15 families. The approved revision raised only expanded tags to 1.15 GB and feed/discovery to 2.20 GB for seven days, with monitored denial/recovery and timed reversion. The transition reserve and aggregate caps remain at the previously committed levels. [Completed funding and exact temporary operation](lifecycle/first-tranche.md#completed-18-december-all-family-review)

### Independent 18 December funding readback

The read-only review reproduced all 24 resource observations from 07:56:10 through 09:51:47 UTC. The minimum free space was 566.874 GB, peak retained WAL was 0.503 GB and reported temporary allocation was zero. Alertmanager returned HTTP 200 to the scheduled 09:00:03 warning. At the closing observation, the comparable 2/6/12-hour increases in PostgreSQL plus Meilisearch were 0.103/0.295/0.588 GB, equivalent to 1.231/1.185/1.176 GB per day over the actual intervals. The scheduled record includes 40 minutes and 8 seconds of queue holds. These are elapsed-time rates under active safeguards. The funding calculation retains the existing 40.74 GB adverse-week allowance. [Scheduled window](lifecycle/first-tranche.md#completed-18-december-all-family-review)

The 10:02:51 effective sample matched all 15 approved ceilings and all 15 existing family reservations, totaling 1.650 GB plus 0.030 GB for search drain. Against the measured peak committed stress, expanded tags have 104.584 MB of room, feed/discovery 49.070 MB and profiles 270.810 MB. The other 12 families also fit. At that cut, PostgreSQL and search plus commitments occupied **12.451515071 GB**. The transition had **1.808484929 GB** left after the adverse allowance, and search had **2.701335168 GB** left under its separate incremental allowance after drain. Physical free space was 566.903 GB. The 100 GB physical reserve, 330 GB normal durable ceiling, 55 GB transition limit and existing pressure controls remain the governing limits. The owner-approved temporary limits are sufficient for this reviewed window. The regular review remains due on 24 December, with the enabled expiry timer confirmed for **25 December at 10:02:50 UTC**. [Per-family closing and activation readbacks](lifecycle/funding-observation-2026-12-18.csv)

The window closed on `97b5de886a61aa8ccbf10c720bcab477f402bb24`. At 10:06 the four healthy application roles shared image `f5396b22c60e` for `d631d5944853eafc23675e03a210af28907aa081` (#211), schema 175, with origin readiness and an allowing lease at 10:06:54. At 10:09:47 all four roles were healthy on the subsequent main revision `7ed3b8f817b9eec0a4ce8adde46353a7874706fa` (#212), image `ad8401954e00`. Origin readiness passed and the observer held intake for the author-analytics drain. GitHub main had advanced to `721c87e578f6b0d7ac58b8c5bd3231e41842b7b1` (#213) at 10:09:33. The 10:09:47 serving read still reported #212. These rollouts are outside the matched measurement window. The verified 592 MB application and edge archive covers the window's release and remains separately priced at 3.50 GB against the existing host deployment/recovery reservation. The transition remainder cannot fund the 26 GB independent search recovery exercise. [Rollback capture and pricing](lifecycle/first-tranche.md#18-december-release-and-rollback-continuation)

The 09:50 task count of 751,913 leaves 148,087 before the 900,000 preservation check and 248,087 before Meilisearch's automatic cleanup threshold. The 20 December advisory remains due. Preserve the existing recovery and retry checks for the task pilot.

### Verified serial lifecycle release close

PRs #211, #212, #213, #217, #215 and #216 passed their required exact-head checks and served successively on schema 175. The final live main is `8541ccc7474b29ce6d8014fff0e9c7bbd06d2d77`. The private archive pool holds seven verified app and edge pairs. A predecessor pair loaded by exact immutable ID with unchanged running container IDs and passing readiness. The public Native capability endpoint and new operator tools are installed. Production reports legacy policy, preserves its current graph, and keeps expiry disabled. The bounded Balanced production audit returned partial coverage and zero old candidates, as expected for a young dataset. Exact release identities, observed counters, current funding, H/G/P/S changes and reconciliation are in the [serial implementation ledger](lifecycle/first-tranche.md#serial-compatible-releases).

### Integrated lifecycle follow-up

The mature kind-1 fixture found five seemingly clear rows in the deployed read-only audit versus two that passed signed evidence and current-winner checks. Exact-head #221 shares one indexed candidate reader between audit and expiry. The current #219 rehearsal also preserves independent primary and census relay cursors, first-seen re-entry semantics, durable policy generations, owner inventory checks and sweep progress in disposable PostgreSQL. H now demonstrates that the restored copy also preserves the legacy writer fence and new writer's exactly-once open recovery. No expiry, authority cut or storage savings were recorded for these results. [Implementation and restore evidence](lifecycle/first-tranche.md#integrated-lifecycle-and-client-compatibility-follow-up)

[#221](https://github.com/nostrmash/nostrmash/pull/221) deployed at `32647e025985f8f1d76f9ee8b5def04d25662854` with all four roles ready on schema 175 and its own exact app and edge recovery archive. Explorer #61 deployed at `0431f26db49e8024512d5d8783c13913798be406`; the SmartFlowSocial read-only adapter merged at `e55f21eb6df7245cc4c8c470c3dd939a2851fa70`. Production capability response remains legacy and reports unknown where historical coverage is unverified. [Release, archive and measurement ledger](lifecycle/first-tranche.md#integrated-lifecycle-and-client-compatibility-follow-up)

[#222](https://github.com/nostrmash/nostrmash/pull/222) deployed exact source `7dc07838714de0d8ce5a2e6718360a5117925e8a` on schema 175 and completed its own verified private recovery capture. The first worker sample measured 470 relay membership rows left intact. The nine-release archive pool now uses about 5.35 GB under the 6 GB cap. The exact artifact identities, post-release readiness, funding, checked source comparisons, measured population growth and search access scope appear in the [release follow-up](lifecycle/first-tranche.md#integrated-lifecycle-and-client-compatibility-follow-up).

### Production readiness follow-up · 18 December

At 17:45 UTC the measured host stock was 553.639 GB free, with 1.453 GB inside the transition envelope after the unchanged 40.74 GB adverse allowance and 1.680 GB commitments. Backend main and live source remained `7dc07838714de0d8ce5a2e6718360a5117925e8a`, schema 175 and Native capability policy legacy. The worker later observed 31,928 unchanged membership rows, 15,466 avoided list reads and 95 avoided surface lookups on that release. A bounded live intake sample covered 230 public canonical IDs, 321 sightings and 1,119 applied-effect receipts. SmartFlowSocial returned the exact live #255 SHA. The latest cap forecasts include feed reversion and profile exposure, with all 15 families reconciled. The archive reservation has a 250.416 MB deficit. The independent search restore and cleanup pilot remain unfunded. Staged changes qualify signed custody, generation control, mature canonical/history replay and cold graph pages. No production savings have been booked for staged work. [Production readiness ledger](lifecycle/first-tranche.md#production-readiness-continuation--18-december) · [Projection and ceiling evidence](lifecycle/economics.md#physical-ceiling-crossing-and-permanent-growth)
