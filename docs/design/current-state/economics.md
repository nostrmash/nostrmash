# What must stop growing

[Decision](../resource-efficiency-v2-current-state-lifecycle.md) · [Measured stocks](ownership.md) · [Executable](../../../benchmarks/durable/current_state.py)

## Three constraints, different answers

1. **Durable stock.** [Existing profile model](../lifecycle/economics.md#physical-ceiling-crossing-and-permanent-growth), sample, 1×, Y3 504.084 GB. Current state 279.117 GB, other pools 224.967 GB. Only **105.033 GB** remains for all current state at 330. Content-heavy other pools alone are **462.59 GB**. Metadata-heavy other pools 188.49 GB. Even eliminating the entire current-state slope leaves **57.58 GB/year** of sample growth.
2. **Recovery.** Keep the same anchor, reserves and stress as the parent. Above 35 GB PG, one more PG GB costs two GB of stressed co-resident recovery headroom. Sample Y3 restore margin −570.99 GB. Even zeroing **all** 279.12 GB current PG state leaves **−12.76 GB**. This rules out a current-state-only fix under that recovery test. It does not show that live restores were attempted or that another recovery topology is qualified. Independent host loss remains unresolved.
3. **Transition.** The current 55 GB envelope is separate and much tighter. The published post-release stressed ordinary margin was only 1.293 GB. The inherited stress test charges 40.74 GB adverse week + 1.68 GB commitments even as modeled stock rises. No modeled day-30 row below is authorized under that temporary envelope. Never treat a lower Y3 as present migration funding.

## Reproduce

From repository root, Python 3.9+ standard library, no network or data downloads.

```sh
python3 -B benchmarks/durable/lifecycle_profiles.py --growth-families
python3 -B benchmarks/durable/current_state.py
python3 -B benchmarks/durable/current_state.py --case combined --detail 1095
python3 -B benchmarks/durable/current_state.py --mix content --rate 2 --stress attack
python3 -B benchmarks/durable/current_state.py --all | wc -l
python3 -B benchmarks/durable/current_state_counterexamples.py
```

3,588 scenarios plus CSV header. `--detail DAY` exposes the disjoint stock components and diagnostics for any day. Built-in checks run the original checks, reconcile all four history controls across every mix/rate at reference dates, verify opening stock, ceiling crossing, re-entry overlap, budget, reuse, throughput and conditional plateau. The two tiny counterexamples and the model are offline calculations. No production savings measured. [Hosted G, H and S work](../lifecycle/first-tranche.md) tests mechanics separately.

## Model contract and limits

- Uses `lifecycle_windows.rolling_stock` and `lifecycle_profiles.estimate`, refit, no H/P credit. Decimal GB from **the original model origin**, not today or actual calendar deadlines. 112,320 outcomes/day = 1×, prior observed 110,679/day = 0.98539×, plus 1.5× and 2×. Same sample/content/metadata vectors. Same 15% creator share through 120 days and 2% exceptional detail tail thereafter. Archive adds priced raw omitted kind-1 detail only, a lower screen. Unpriced old losers, additional kinds, recovery indexes and backfill can make it larger. The broad row is the published rolling-history-only control with broad indefinite state. It is not a forecast of the exact Legacy implementation.
- **No credit on the first 30 days of state**, a common 22.09 GB sample base. Treat the parent's linear post-30 slopes as offered new cohorts. Calendar age starts at modeled cohort entry, so first retirement is delayed, e.g. day 30+180. Rates are net allocated equivalents, not gross insert counts. 38.75 GB/year winners incl versions, 24.30 identity, 23.69 edges, 1.35 normalized lists. Split winners into 20% surviving version costs (5–40% tails tested) and heads, kind-3 share of heads from inherited weighted mix, remainder 0/10002. Identity 85% author, 15% destination-only auxiliary costs tied to source retention. Keys inside edges already paid for. Addressable and residual growth outside these pools unchanged.
- For illustration convert author flow at 4,500 B per author-equivalent, source flow at 1,600 B × 100 edges per source. ~12,576 and 406 per day respectively, **not estimates of unique people**. Lifecycle scenarios add 256 B per retained author-equivalent for activity incl index. New rows for graph-only sources, additional indexes, custody and proof fences require a measured price before adoption. Just 128–512 B per permanently remembered author at that flow costs another 0.59–2.35 GB/year before extra coordinates. Permanent stubs do not plateau.
- Stress assumptions, not survival estimates. Protect 5% of each incremental byte stream indefinitely, 25% adverse. Of optional entrants 15% remain continuously relevant. For degree-weighted pools use two source classes, 95% × 40 edges and 5% × 1,240, with 12% and 35% continuous respectively. Weight contacts, normalized lists and edges by degree. Doubling degree scales edges/lists only, underpricing extra signed bytes. 1.5× discoveries and 2× attack multiply incremental state only. The persistent stress adds 55 percentage points to continuous shares.
- Remaining entrants have one initial activity, then up to three 240-day renewals, conditional probability .35 each (.85 adverse). Each episode covers the first 90 days hot, then dormant to horizon. Integrate over arrival days weighted by survival, subtract overlap with next episode, count reinsertions only after gaps and re-materialized fractions after dormancy. Deliberately exposes sensitivity around the gap, **not an inferred optimum**. Real tests need a gap distribution, degree-conditioned returns, unknown residence and correlated obligations.
- `bothN` retires eligible ordinary heads, author, destination extras, edges and lists after N days, leaves version burden separate. `split` uses 365/180 profile and graph. `tier` additionally keeps 35% of dormant identity and destination cost, 15% normalized lists, no dormant edges, full heads and activity until expiry. `proof` retains signed heads indefinitely while thinning projections. `versions` removes only the optional post-30 version tail. `scoped` combines tier + versions with 60% of optional new graph demand admitted at source. This share is a test of acquisition exposure, **not** a proposed random sampler. Discovery and creator coverage losses must be independently measured. `binary` applies .775 only to incremental surviving edge demand including dictionary. No other graph savings multiplied into signed bytes.
- Apply expiry to the admitted cohort. Eligible freed bytes × (1 − drain) remain as debt. Processed bytes × (1 − reuse) remain allocated separately for index and heap incl TOAST. Approximate index shares .80 edges, .50 others. Central drain 100%, reuse 85% each, weak 25%, strong 100%, index-drag 25% index and 100% heap, slow drain 50%. This models additional avoided growth against a refit that already embeds churn. No assumption of OS block release. Real drain must beat arrivals in bytes, fanout and WAL. The tail can get **worse** after retirement when churn buys little reuse.
- `budget` caps *additional optional* physical state at 60 GB after scope, inclusive of activity, debt and stranded bytes. `combined` adds G. Fixed opening, protected bytes, demand cache, nonstate and recovery outside. When binding, `unmet` is offered less feasible stock, never existing rows to delete. Allocations by category are pro rata illustrations after the cap. A real allocator must refuse work prospectively, prioritize by product and fund full bundles before commit. No assumption it can rescale incumbents, reclaim stranded pages or preserve a fixed coverage percentage. This is an optimistic feasibility bound. `compact_trial` uses combined with 30 ordinary and 180/90, `balanced_trial` 90 and 365/365. Trials do not define shipped presets.
- One 8 KiB successful 24h cache allocation per offered cold lookup (1,000/day × rate, adverse 10,000) plus returning expired source/author episodes, before throttles. Central combined ~1,103/day, ~9 MB at one-day occupancy. At three relays up to 3,311 relay attempts/day before retries and coalescing, ~3.47 GB/day at a 1 MiB per-relay upper test, not expected traffic. Adverse returns ~10,439/day combined vs ~32,937/day for both180. CPU, revalidation, privacy, negative misses, list sizes, peaks and cache churn remain gates. No new graph lookup actually exists here.
- `--detail` sums `opening` + seven state families + activity as `state`. Equivalent alternate split = opening + active_GB + dormant_GB + protected_GB + debt + unreused. Add cache, base, notes/other and archive add-on, engagement, secondary, recent, transitions (historical graph), operations, census, daily_and_receipts and hourly (historical effects), residual, live_search, task_growth, recovery. Base includes initial engine. Do not add diagnostic counts, heap/index gap splits or PG/engine subtotals again. No credit for search, spam, abandoned rank indexes or deployment cleanup.
- Host stress = 539.502334 − (total − 10.100836) − 171.68 − 40.74. The 171.68 includes 100 reserve, 15 WAL/temp, 35 deployment/restore, 15 burst, 5 other and 1.68 commitments. Stressed full PG restore subtracts max(0, PG − 35) again. Transition = 55 − total − 1.68 − 40.74. Use the same vintage throughout. Replace all anchor inputs together after observed recalibration. No simultaneous use of recovery space by G, H, S, rollback or rebuilds.

## Results

Sample 1× central. GB including engine and extra recovery. Last two columns are the first model day at 330 and first nonpositive stressed full PG restore margin, respectively. Day 365 is Y1. Late = Y10 minus Y9. Monotonic stock search to day 3,650. Rounded.

|Case|30|90|180|365|Y2|Y3|Late total / state per year|330|Restore|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|broad|62.9|102.6|138.9|212.7|358.4|504.1|145.7 / 88.1|659|342|
|ordinary30|62.9|96.9|133.2|207.1|352.7|498.4|145.7 / 88.1|674|357|
|ordinary180|62.9|102.6|148.1|221.9|367.6|513.3|145.7 / 88.1|636|317|
|archive|62.9|102.6|141.0|219.2|373.6|528.0|154.4 / 88.1|627|327|
|binary|62.9|101.7|136.7|207.9|348.2|488.5|140.3 / 82.8|683|354|
|versions|62.9|101.5|136.3|207.0|346.4|485.8|139.4 / 81.8|688|356|
|both30|62.9|98.4|122.0|172.0|270.4|369.4|98.7 / 41.2|950|494|
|both90|62.9|102.8|130.7|183.8|283.3|382.5|98.7 / 41.2|901|447|
|both180|62.9|102.8|139.4|197.1|302.5|402.3|98.7 / 41.2|831|388|
|both365|62.9|102.8|139.4|213.8|326.0|423.8|93.9 / 36.3|745|339|
|both730|62.9|102.8|139.4|213.8|360.7|472.8|93.9 / 36.3|654|339|
|profile365 only|62.9|102.8|139.4|213.8|340.6|459.2|116.3 / 58.7|698|339|
|source180 only|62.9|102.8|139.4|206.7|336.1|463.0|126.5 / 68.9|713|357|
|split|62.9|102.8|139.4|206.7|316.0|414.7|96.0 / 38.4|781|357|
|tier|62.9|102.8|135.2|197.4|302.6|401.4|96.8 / 39.2|830|386|
|proof|62.9|102.8|135.2|198.9|318.3|435.9|116.9 / 59.3|767|381|
|scoped|62.9|99.4|127.9|183.2|275.9|362.3|84.6 / 27.0|957|449|
|budget|62.9|99.4|127.9|183.2|258.0|320.1|62.0 / 4.5|1154|449|
|combined|62.9|98.9|126.9|181.2|257.5|319.3|61.8 / 4.2|1159|459|
|compact_trial|62.9|93.2|120.6|167.9|251.9|313.7|61.8 / 4.2|1192|527|
|balanced_trial|62.9|98.9|126.9|182.4|257.5|319.3|61.8 / 4.2|1159|453|
|frontier|62.9|98.9|117.4|142.6|161.3|165.5|4.2 / 4.2|>3650|>3650|
|flat_test|62.9|98.9|117.4|142.6|161.3|165.5|0 / 0|>3650|>3650|

**How much of 88.09?** Independent effects vs broad, never sum them. G alone saves 5.33 GB/year conditionally, versions 6.26 (1.56–12.52 at tested shares), profile alone 29.37, graph alone 19.16, both180 46.93, both365 51.74. The shorter horizon causes extra reinstalls at the assumed 240-day return. Keeping heads while thinning saves 28.80. A sequential comparison gives split 49.71 avoided, tier gives back 0.84 from rematerialization while lowering Y3, scope plus version work takes total avoidance to 61.06, optional cap to 83.63 and then G to 83.89. At a binding cap most G benefit is **coverage**. It reduces unmet Y3 demand 42.25 → 37.89 GB. It cannot be booked again as 22.5% off every edge.

**Combined Y3.** 254.32 PG, 32.57 engine, 32.42 extra recovery. State 94.33 = 22.09 opening + 30.74 hot + 15.77 dormant + 12.25 protected + 13.49 unreused (5.98 heap, 7.51 index), rounding. Stressed host +17.87, PG restore −201.44, old transition −306.73. After saturation unmet optional demand continues growing ~21.26 GB/year, so even stable allocated stock can conceal collapsing coverage. A funded deployment needs floors for useful served work too.


## Sensitivity and the plateau test

Y3 central GB. Combined adds annual growth and day at 330. Last column is an intentionally optimistic stationary target and its stressed restore margin. All cases × all stresses available with `--all`.

|Mix × rate|Broad|Both365|Combined / annual / day|Unmet|Flat target / restore|
|---|---:|---:|---:|---:|---:|
|sample .98539|497.0|418.0|315.8 / 60.9 / 1180|36.5|164.3 / +68.9|
|sample 1|504.1|423.8|319.3 / 61.8 / 1159|37.9|165.5 / +66.5|
|sample 1.5|745.6|625.2|438.4 / 92.7 / 668|86.8|207.7 / −14.6|
|sample 2|987.1|826.6|557.6 / 123.6 / 423|135.8|250.0 / −95.7|
|metadata .98539|487.5|401.3|283.0 / 52.8 / 1420|45.9|154.2 / +88.7|
|metadata 1|494.4|407.0|286.0 / 53.6 / 1395|47.5|155.2 / +86.7|
|metadata 1.5|731.1|599.9|388.5 / 80.4 / 830|101.2|192.3 / +15.6|
|metadata 2|967.8|792.9|491.0 / 107.2 / 547|154.9|229.4 / −55.4|
|content .98539|658.7|600.4|541.3 / 123.8 / 537|4.1|218.4 / −37.1|
|content 1|668.2|609.0|548.1 / 125.7 / 525|5.1|220.5 / −41.1|
|content 1.5|991.7|903.0|781.7 / 188.5 / 275|37.6|290.2 / −176.0|
|content 2|1315.3|1197.0|1015.2 / 251.4 / 151|70.1|359.9 / −310.9|

|Sample 1× stress|Both180 Y3|Tier Y3|Combined Y3 / annual|Unmet GB|
|---|---:|---:|---:|---:|
|Central|402.3|401.4|319.3 / 61.8|37.9|
|1.5× discovery|479.9|478.5|325.4 / 63.9|86.8|
|2× degree|445.7|439.3|322.2 / 62.8|54.1|
|Weak reuse|521.8|503.3|319.3 / 61.8|125.9|
|Strong reuse|372.4|375.9|319.3 / 61.8|15.9|
|Index drag|459.1|452.9|319.3 / 61.8|77.1|
|25% protected|424.5|423.7|368.3 / 78.6|17.3|
|High return/demand|470.7|454.4|319.4 / 61.8|80.3|
|Half drain|486.9|473.6|319.3 / 61.8|100.2|
|Persistent|474.3|474.5|319.3 / 61.8|92.8|
|Combined attack|1029.9|984.4|458.4 / 109.4|343.0|

The attack combines 2× discovery and degree with high returns, persistence, protection, weak reuse and half drain. Higher required share reduces optional *unmet* by moving demand outside that cap. An operator must see both. Reuse 25% turns both180 into **155.3 GB/year**, worse than broad. High sustained admission cannot be funded from logical deletes.

**What would falsify the negative verdict?** `frontier` holds every nonstate pool at day 120, including corrections, daily/hourly history, tasks, residual, recovery and exceptional detail. This is a joint break-even test. It still grows 4.20 GB/year in protected sample state. `flat_test` further assumes exactly stable required stock after Y3 through completed obligations, economic admission or genuine saturation, never deleting open liabilities. Algebraic sample plateau 165.5 GB including modeled recovery. No evidence currently supports either freeze. It would leave room for only ~33.25 GB more co-restored PG stock under that stress. At 1× content even this extreme target lacks 41.1 GB of restore space. With that mix and all else flat at least ~20.6 GB of additional co-restored PG reduction or a separately demonstrated lower-peak recovery method is needed. The 55 GB temporary limit still binds before any such target.

**Verdict.** Physical stationarity is possible for a controlled workload on paper. There is no credible unconditional plateau for broad new signers, exact all-time author sets, open financial/enforcement obligations, unpriced residual and continually growing recovery. Require measurements of the demanded service and failure rates under the same budget. If dynamic supply cannot meet the approved product floor, state the remaining funded horizon and pause optional expansion. Do not equate rejecting more useful work forever with a successful plateau.
