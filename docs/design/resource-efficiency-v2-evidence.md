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
* All seven remain open proposals, absent from main. Do not retry the same #168 mixed duplicate or #166 relay staging experiments. Reopen only on material aged cost, a changed mechanism that specifically addresses the failed gate and net benefit after migration. No index deletion by scan count. Index replacement requires demonstrated consumer parity, including FK cascade cost.

## Implementation ledger

17 December UTC. Main was `cc49e068c3a8975ba3af04537bd52cd37a5f2c21` when implementation began. Coolify reported this revision with all roles and edge healthy. The epoch audit still showed migration 175. Requirements and measurements from the planning commit remain above.

| Work | Implementation | Release decision |
|---|---|---|
| A | Relation and cutoff probes, committed scan counters, cursor resets, pass timing and profile queue producer attribution. [#198](https://github.com/nostrmash/nostrmash/pull/198) | Pending exact checks and Coolify verification. |
| B/C/E | Signed replay fixtures, author-day wire fixture, lane/kind outcome counters and offline trace comparison. [#199](https://github.com/nostrmash/nostrmash/pull/199) | Pending hosted DB fixtures. Historical semantics and live relay ordering are preserved. |
| Search | Skip verified matching startup settings and exercise supported task cleanup and same-version snapshot recovery on fresh hosted containers. [#200](https://github.com/nostrmash/nostrmash/pull/200) | Pending CI rehearsal. Any production task or snapshot removal requires a separate decision. |
| Profile repairs | Preserve forced follower repair during the unrelated projectionless cleanup. Coalesce identical unclaimed forced marks and retain the re-mark of claimed jobs. [Draft #201](https://github.com/nostrmash/nostrmash/pull/201) | Production deletion-path change requires owner approval and a measured repair drain. The two commits can be considered independently. |
| D | Current supersession SQL and eligibility retained. | First measured passes cleared their debt. Record the next comparable scheduled cutoff before considering a change. |

### Continuity and profile work

12:43:48 observer reported 551.724 GB available, PG 1.984, Meili 7.666, retained WAL .453, scratch zero. Including 1.680 of commitments, transition use 11.330, remaining 43.670. At 12:38 the remaining family limits included feeds 1.052 GB, profiles 1.303, tags .865 and queues .916. Queue-depth and drain holds recovered. Current allotments remain under v1. The 12:30 alert service ran successfully. The scheduled 14:55 and 18 Dec 07:55 observation timers were present.

At 12:48:46 the catalog reconciled 1,987,884,735 PG bytes to 1,589,452,800 covered by the observer's family limits, 380,772,352 other user-relation bytes and 17,659,583 outside user relations. The 14 largest unfenced relations total 284,966,912 bytes. Major components are relay memberships 31.38 MB, canonical attributes 33.47 MB, purge queue 29.75 MB, three serving trust relations 69.67 MB, global ranking stage 13.80 MB, replaceable pointers 20.06 MB, hourly history 17.62 MB, census 17.30 MB and daily kind authors 13.62 MB. These are allocated bytes including indexes. There is 95.81 MB in the smaller unfenced relations. Classify them with the catalog report before using the residual slope as a single economic input.

The discovery rescore log reported 14 enqueues at 12:07:57. The trust refresh completed at 12:08:01 with 29,612 rows after the trusted-follower recount. The 12:38 refresh completed with 30,113 rows. Between 12:33 and 12:48, PG showed another ~27.6k pending profile inserts and deletes, with only 16 estimated live rows and ~23.58 MB of index allocation at readback. This narrows the likely source to trust recount/repair. It does not by itself quantify repeated keys. The profile queue has a source-level defect worth testing. `purgeProjectionlessProfileStats` ignores `requires_public_stats`. A follow target without authored events or engagement can repeatedly lose its forced mark before the absolute repair creates its missing header. The store already has a guard that re-marks claimed repairs. #201 protects that mark in the bounded page and adds the coalescence guard for unclaimed repairs. A first successful repair wave may increase actual work versus prematurely discarding the marks. Measure initial legitimate repair volume and rate against profile queue holds and foreground SLOs before considering release.

### Meilisearch lifecycle

Running 1.56.0, digest as pinned in CI. At 12:32 the engine volume used 7.666 GB, with 4.503 GB under tasks, 3.091 GB in snapshots and .071 GB of indexes. The one snapshot dates to 1 Nov 18:08 UTC, with a matching successful snapshot task enqueued at 18:02. Its current operator owner and recovery objective are unverified. It predates the December epoch and lives on the same host. Preserve it until its recovery use and replacement are explicitly decided. No automatic snapshot environment setting or previous task deletion was visible. At 12:39 /stats showed 4.575 GB allocated and 4.553 GB used for the database, excluding associated snapshot files. The API reports combined engine bytes. It does not identify free task pages on its own.

At 12:39 the task service had 738,994 records, including 738,978 successful, 5 failed, 11 canceled and no pending tasks at that instant. About 16.8k tasks/day extrapolated from 748 in 64 minutes. At 12:49 there were 846 new tasks since 11:35, of which 837 document updates (130 notes, 341 profiles, 366 generic). Six settings tasks coincided with the last release. 698,793 successes finished before 3 Dec 12:00. Per-index counts do not measure redundant updates. Superseded IDs can still mark changed profiles or documents, including normalization and retry. Skipping those tasks would require proving exact document equality and coherent concurrency at every writer.

At 1.56.0, automatic cleanup starts at one million tasks and queues up to 100,000 old terminal records for removal. This is a count threshold. At the sampled rate it would take roughly 16 more days, assuming stable rates. The exposed index compaction implementation targets an index, not the shared task store. A snapshot copies the task DB and indexes in compact form to scratch and packs a new temporary archive before replacing the named snapshot. A same-version import requires a fresh DB directory. Version 1.56.1 fixes a task-database map sizing problem during snapshot creation and includes security fixes. Review an engine patch and same-version recovery separately from the lifecycle decision. [Pinned scheduler](https://github.com/meilisearch/meilisearch/blob/v1.56.0/crates/index-scheduler/src/queue/mod.rs) · [Task deletion API](https://www.meilisearch.com/docs/reference/api/async-task-management/delete-tasks) · [Snapshot mechanism](https://github.com/meilisearch/meilisearch/blob/v1.56.0/crates/index-scheduler/src/scheduler/process_snapshot_creation.rs) · [1.56.1 release](https://github.com/meilisearch/meilisearch/releases/tag/v1.56.1)

**Approval candidate.** Start with successful ordinary document tasks finished at least 14 days ago. Preserve every pending, processing, failed, canceled, snapshot, settings, swap and recovery task. Select 500 oldest explicit IDs per operation using the bounded task API and verify the status, type and cutoff in the DELETE filter. Wait for the maintenance task to reach terminal status and verify the same UID and count before considering another page. Stop for search backlog, failed waits, pressure, new recovery or overlap. A ceiling of three 500-ID batches/hour would allow 36k/day, ahead of the observed 16.8k/day. Stage a single supervised batch first, measure actual work, latency and refill through at least three cycles, then price a catch-up period. At that ceiling, about 36 days would be needed to retire 699k excess tasks while processing 16.8k arrivals/day. A faster drain requires new measurements and scope approval. Logical deletion is irreversible. Confirm older successes are unused in client retries, archive any audit summaries needed and verify a recovery generation before approving execution.

Keep the November snapshot until a replacement has an owner, offline or independent recovery coverage, same-version import proof, search/query parity and a checked point for durable retry catch-up. If filesystem reclamation becomes necessary, compare a restored compact snapshot in a separate volume. Price old DB + old snapshot + new scratch + temporary archive + restored copy + catch-up through rollback. Use actual allocated blocks and allow for simultaneous copies. Snapshot and archive permissions and keys are part of recovery. The old volume and checkpoint remain authoritative until validation. Neither the currently allocated 4.503 GB tasks nor the 3.091 GB archive is available as approved credit. Check both residual and high-water behavior after maintenance.

### Storage candidates beyond the current release

* **Correctable historical counters.** Keep per-projection receipts for the named exact replay/correction horizon and use a finalized, explicitly incomplete state outside it. Test replay across the canonical and receipt sweeps with #199. Compare the 35-day existing-receipt option against a fixed binary ID set per supported scope. A binary identity alone still needs exact projection ownership, a cursor and replay eligibility. A probabilistic set may suppress a legitimate event. Neither historical contract nor table representation changes in this tranche.
* **Bounded supporting hour buckets.** The 30-day discovery and four-week local-time reader use windowed hourly facts. Preserve 90-day activity windows and correction boundaries and reproduce weekday/DST tests. The SGI first-import guard counts every hourly bucket, including old and zero rows. Run a fixture with thousands of older buckets plus a newest accepted row, feed its exact input count to the limit checker, and compare a cap-preserving per-author old-row tally while keeping scope and outstanding repairs intact. Test recovery using durable history and corrections. A prune or new tally requires separate approval. Current hourly provision is only ~6 GB/year under M.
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

Changing only the engine assumption is insufficient. If the entire engine slope ceased at day 90, M central at 1×/1.5×/2× would use 578.1 / 862.3 / 1,146.5 GB at year three. H would use 1,004.8 / 1,502.5 / 2,000.1. This is a counterfactual. It verifies that a lifecycle correction cannot by itself fund mature acquisition. Leave the executable central model intact until co-aged task, index and source growth can be priced separately.

Indexed GitHub source searches found no direct use of `discovery/stats/kinds` in Explorer or SmartFlowSocial. The public route and its OpenAPI documentation remain consumers in their own right. Legacy sums author-days and includes future buckets unless constrained elsewhere. A corrected version needs an explicit calendar basis and coverage state. An exact completed UTC date range can use `COUNT(DISTINCT pubkey)` over `kind_author_daily` between the lower inclusive and upper exclusive dates, starting with 1/7/30 fully observed days. An exact rolling window instead needs timestamped signed contributions or equivalent sub-day evidence with matching look-back and correction boundaries. Day aggregates cannot reconstruct its boundary hours. Keep a versioned opt-in or endpoint and test stale cache, gaps and late arrivals before approval.
