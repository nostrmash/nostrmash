# Product economics and refusal to overpromise

Decimal GB. [1,008 combinations](scenarios.csv) include mix, rate, policy, avoidable cost share, day, PG, live engine including existing snapshot, one extra independent recovery generation, combined demand, normal and host margins, restoration, transition, coexistence and late slope. Reproduce from repository root with Python 3 and no service credentials.

```sh
python3 -B benchmarks/durable/capacity.py
python3 -B benchmarks/durable/lifecycle.py > /tmp/lifecycle-review.csv
cmp /tmp/lifecycle-review.csv docs/design/lifecycle/scenarios.csv
python3 -B benchmarks/durable/lifecycle_frontier.py
python3 -B benchmarks/durable/lifecycle_checks.py
python3 -B benchmarks/durable/lifecycle_prices.py | cmp - docs/design/lifecycle/prices.csv
```

[Policy code](../../../benchmarks/durable/lifecycle.py) calls [capacity.stock](../../../benchmarks/durable/capacity.py) for every vintage. Its assertions cover accounting, original prices, horizon monotonicity at breakpoints, no additional abuse benefit on removed cohorts and current stress. [Frontier](../../../benchmarks/durable/lifecycle_frontier.py) isolates obligations and solves break-even. These are engineering sensitivities with deliberately unearned discounts, not forecasts with confidence intervals.

## Inputs and interpretation

* Initial stock is the paired 20:42 sample 10.100836031 GB. The inherited assumed fresh recovery generation is added from day zero. Actual unspent allocation has no such new copy. No credit for the previous reset, SQL or search compaction, recent queue repair, or S. The model preserves the old per-cohort prices, including separate independent history, transitions, operations, first/secondary origins, task high-water and mixed residual. 4.519334 GB task and .083 GB index **reference levels** in the recovery formula remain at calibration, ~.012 GB below the more recent components. Reprice recovery at execution.
* M = 1,794/2,080/501/296/139/170 of 4,980 in profile/list/contact/note/engagement/other order. H content = 18/12/10/30/28/2%. T metadata stress = 43/40/14/1/1/1%. Hold distinct-signer, edge expansion and calibrated residual formulas from the refit, including constant initial graph rate across mixes. Real shifts need direct measurement. 1× = 112,320 inserted outcomes/day. New trailing observation 110,679/day is a separate 0.98539× series. 1.5× and 2× multiply productive insertions at the given mix with all linked costs. No authorization to raise attempts. If extra attempts buy only duplicates, use the same insertion line and reprice CPU/WAL separately.
* 1 **Broad** = refit, including existing maintenance. 2 **Defense** keeps all contracts. No proven extra annual saving. Adverse 0, experimental .02 and favorable .10 mean fully avoidable **cost fractions of still-retained note/other detail beyond day 35**, not measured malicious-user shares. Early work and all other costs remain. These stresses require a proven exclusion safe for all readers. A discovery-only flag usually saves less. Exact duplicate and rejected outcomes already absent from insertion prices cannot be subtracted again.
* 3 **Balanced test** keeps global current state. Uses H shared receipts and P rank/hour hypotheses, G .775 of legacy growth including proofs instead of .70. Applies a 120-day ceiling to incremental note/other source cost, except 15% continuing at full marginal price. This is a conservative operational delay for removal and an aggressive assumption about dependency closure. Keep all existing shorter clocks. The retained tail must fund pins, references, correction, retrieval and exceptions. No savings from identity, authority, independent daily/aggregate evidence, secondary origins, task records, mixed residual or unpriced future product restrictions beyond the explicit formulas. Does not authorize expiry. Without the structural hypotheses this policy alone costs 520.7/725.7/497.9 GB at year three.
* 4 **Minimal test** keeps 35 days of broad detail, funds 10% of incremental note/other cost in days 36–120, 2% thereafter and 20% of incremental winners, graph, lists and identity after day 30. Interpretable only as prospective admission of a narrow creator-and-dependency cohort. A 20% marginal cost share need not equal 20% of people. All existing bytes remain. No automatic cutoff of existing proofs or supported creator obligations. If pins exceed allocations, fail this scenario. Price other history, engine and residual as broad rather than assuming savings. Loses general audience completeness, global ranking comparability, older search, unselected history and reliable long-tail replies. Even new reachability and trusted admission can change. Cannot be packaged as parity.
* Order is structural first, then policy on surviving costs, then verified avoidance. Cost for detail at day d is the stock through the horizon plus the pin fraction × growth beyond it. Absent separate evidence, do not multiply all PG or recovery by an assumed spam share. Example M at year three, 611.0 broad → 571.3 structure → 485.8 policy → 483.4 at 10% avoidance. Taking the 11.6 GB broad defense benefit again would overstate the net. If new exact keys cost another 128 B per insertion beyond day 120, add ~14.0 GB at 1×. Only add genuinely new disjoint keys.

## Demand

All zero additional abuse credit, 1×. Y5 illustrates continuing marginal demand. Breach is first whole day above normal cap, not approved runway.

|Mix/policy|30d|90d|180d|Y1|Y2|Y3|Y5|Late GB/year|Breach day|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|M broad|62.9|102.6|148.1|241.7|426.3|611.0|980.3|184.7|540|
|M defense|62.9|102.6|148.1|241.7|426.3|611.0|980.3|184.7|540|
|M balanced|62.8|101.4|138.5|208.7|347.3|485.8|762.9|138.5|685|
|M minimal|62.8|85.6|103.3|138.7|208.4|278.1|417.6|69.7|1367|
|H broad|82.1|150.8|230.3|393.8|716.3|1038.8|1683.9|322.5|293|
|H defense|82.1|150.8|230.3|393.8|716.3|1038.8|1683.9|322.5|293|
|H balanced|82.1|149.1|205.1|299.0|484.4|669.8|1040.6|185.4|426|
|H minimal|82.1|123.4|155.4|217.4|339.9|462.3|707.1|122.4|701|
|T broad|59.8|93.5|131.4|209.4|363.3|517.1|824.9|153.9|652|
|T defense|59.8|93.5|131.4|209.4|363.3|517.1|824.9|153.9|652|
|T balanced|59.7|92.4|126.5|195.2|330.5|465.9|736.7|135.4|729|
|T minimal|59.7|79.6|95.6|128.0|191.8|255.7|383.4|63.8|1520|

|Y3|Observed rate|1.5× / 2×|1× with .02 / .10|1× PG + engine + new recovery|Host stress margin / with PG restore|
|---|---:|---:|---:|---:|---:|
|M broad|602.4|906 / 1201|611 / 611|546.0 + 32.6 + 32.4|−274 / −785|
|M defense|602.4|906 / 1201|608.7 / 599.4|546.0 + 32.6 + 32.4|−274 / −785|
|M balanced|479.0|718 / 951|485.3 / 483.4|420.8 + 32.6 + 32.4|−149 / −534|
|M minimal|274.4|407 / 535|278.1 / 277.8|213.1 + 32.6 + 32.4|59 / −119|
|H broad|1024.0|1548 / 2057|1039 / 1039|963.0 + 37.7 + 38.1|−702 / −1630|
|H defense|1024.0|1548 / 2057|1030.8 / 998.8|963.0 + 37.7 + 38.1|−702 / −1630|
|H balanced|660.4|994 / 1319|668.2 / 661.6|594.0 + 37.7 + 38.1|−333 / −892|
|H minimal|455.8|683 / 904|462.1 / 461.3|386.5 + 37.7 + 38.1|−125 / −477|
|T broad|509.9|765 / 1013|517 / 517|453.5 + 31.9 + 31.7|−180 / −599|
|T defense|509.9|765 / 1013|516.6 / 514.7|453.5 + 31.9 + 31.7|−180 / −599|
|T balanced|459.4|688 / 911|465.8 / 465.4|402.3 + 31.9 + 31.7|−129 / −496|
|T minimal|252.2|373 / 490|255.7 / 255.6|192.0 + 31.9 + 31.7|82 / −76|

## What has to give

Balanced M at day 120 is 115.8. Remaining allowance 219.7 MB/day vs modeled ~380. H is 174.6, allowing 159.4 vs ~508. M year-three state alone is 253.6 (winners 113.45, edges 59.16, lists 4.36, identities 76.61). Independent receipts/daily 22.51, hourly 8.67, residual 57.35 and engine plus generation 65.0 remain. H residual alone 138.22, daily/receipts 66.95, hourly 25.78 and engagement 35.86. Measure what these families actually contain before assigning a reduction. Zero continuing note/other detail after day 120 still costs 470.7/618.9/462.7.

**Marginal state test.** Freeze all incremental current state after day 30. M still costs 252.69 before its 233.12 GB marginal state, leaving only 33.2% affordable. T allows 47.1%. H already costs 500.36 before any of the 169.47 marginal state. Even full physical absorption of post-120 residual, operations, secondary, transition, recent and census growth raises M's affordable marginal state share only to 64.4% and leaves H ~33.5 GB over before that state. That is a break-even calculation. No such reuse has been demonstrated. The corresponding throughput ceilings **if all linked costs scaled together** at Y3 are M/H/T .524/.304/.623 of 1× broad, .665/.476/.694 balanced, 1.202/.700/1.317 minimal. These are upper bounds for product planning, not rate settings.

**Permanent test.** Bounded time alone works only if an upper arrival rate and maximum expansion, delayed dependents, winners, receipts and exceptions are all bounded. In steady state every additional permanent coordinate, voter, first-seen record, lifetime contribution, proof or archive revision must either displace funded state under an approved contract or fit a proven plateau. At 1× even another 100 permanent bytes per insertion adds 4.10 GB/year. To stay under 330 indefinitely, net late allocation must approach zero with bounded peaks. For M minimal at Y3 only 51.9 GB remains. Ten additional years permit 5.19 GB/year, versus 69.7. A narrow product still needs capped supported populations and aggregate/receipt succession. No honest evergreen promise on current evidence.

## Physical and migration constraints

Host margin = 539.5023 − growth above starting stock − 100 reserve − 15 WAL/temp − 35 deploy/recovery − 15 burst − 5 other − 1.680 outstanding. Stress subtracts 40.74 separately. Normal 330 still binds before 337.18 host stress allowance. PG restore subtracts max(0, PG−35) assuming that operation alone uses the 35 envelope. Never plan overlapping recovery and deploy within one allowance. Even minimal M cannot restore full PG beside itself in Y3. Price an independently verified isolated target or controlled in-place disaster recovery with owner-accepted downtime. No provider capacity, archive retirement or new host assumed.

**Conditional restore deadline.** If the service requires a whole second PostgreSQL image on this host during an adverse week, the pricing above requires 2 × PG + engine + new recovery ≤372.18 GB once PG exceeds 35. This is a more demanding availability choice than disaster recovery with downtime. The solver gives the following last whole days with nonnegative host stress after the extra copy in the balanced test. Time is measured forward from the model anchor, without renewing any actual transition authority.

|Mix|1× day · PG / total GB|1.5× day|2× day|1× day-120 restore margin GB|
|---|---:|---:|---:|---:|
|M|351 · 168.7 / 203.4|189|110|166.0|
|H|172 · 170.7 / 201.0|82|54|50.8|
|T|388 · 168.1 / 203.7|222|140|188.6|

At H day 120, only ~25.4 GB of additional PG fits if engine and generation stop growing. Each extra GB of those removes another .5 GB from the PG allowance. A proposal to guarantee continuous local recovery must cover this constraint, rollback lag and all real peaks. A matched external restore needs evidence of allocated space, access and latest recoverable point. A service accepting downtime needs tested recovery time, original archive access, post-snapshot replay and a decision on data at risk. Neither alternative is assumed available. These are storage tests, not predictions of a failure.

Temporary stress = 55 − demand − 1.680 − 40.74. The new recovery generation already breaks it at day zero. All day-30 scenarios exceed even 55 before coexistence. This is a temporary control and requires active renewal/replacement well before then. No migration is funded by a positive normal margin. Current detailed comparison in [storage](storage.md).

* Coexistence screen in CSV charges balanced/minimal a current .35 G copy floor plus incremental legacy edge cost, one extra open H key stock at 320 B × (112,320+50,000) × up to 36d × rate, one P generation 900 B × notes/day × up to 121d. Balanced day 30 ~9.30/10.03 GB, day 365 ~31.90/34.84. Minimal day 365 ~14.51/17.45. This is a stress bundle, not a simultaneous rollout. Broad/defense have no proposed structural copy. Include legacy P paths and rollback generations separately when still resident. Charge unpriced membership, residual old indexes, invalid builds, scratch, lag, stop time, dual writes, pins and catch-up at actual vintage before release. At least 2× bulk PG allocation as a generated WAL sensitivity, not retained disk.
* S rehearsal replaces the single modeled extra generation with max(26 GB, five generation sizes) as a stress test. Today the 26 estimate covers 6 staging + 6 archive + 12 isolated restore + 2 catch-up. Do not combine with a second assumed funding pool. The volume snapshot and task high-water are retained. The CSV prices normal duty, temporary coexistence and independent rehearsal separately. Quantify drift after capture including tombstones. Provider failure, task receipt loss or inability to fund rollback vetoes any deletion.
* Scope changes require prospective cut first. Measure closure instead of bulk copying the archive. Keep pre-change data through rollback, initially charge **broad** stock plus all new manifests. No lifecycle version is operationally funded by these estimates. [Migration gates](../resource-efficiency-v2-durable-architecture.md#pay-for-coexistence-first) still apply.

## Deployment policy sensitivities · 18 December

Run `python3 -B benchmarks/durable/lifecycle_profiles.py` from the repository root. The executable reuses the capacity and rolling-window models. It emits 30/90/180-day, one-, two-, three-, five- and ten-year values by sampled, content-heavy and metadata-heavy mixes. Rate scenarios use the prior observed useful rate, model base rate, 1.5× and 2×. It reports separately the current-state stock, optional projection sensitivity, avoidable acquisition sensitivity, archive add-on, normal margin, extra recovery and transition stress. Tests check stock reconciliation and independence of policy dimensions. The published earlier 30/90/120-day series reproduces byte for byte.

An operator can add an arbitrary finite horizon and change the storage budget without repricing a cohort as a different type of data. For example, `--custom-days 365 --durable-ceiling 550 --host-free 800 --physical-reserve 125 --transition-ceiling 75` adds a 365-day scenario for a different host. `--custom-unlimited` adds signed canonical archive coverage with independently priced optional discovery and superseded-version choices. Budget flags apply to decimal GB scenario margins. The model still uses the measured NostrMash workload and recovery assumptions unless the operator substitutes evidence for those inputs.

Zero credited structural work, zero avoidance, 1×. The base for these scenarios remains the original matched model anchor. The later funding preflight verifies a new stock and pressure cut on a young database.

|Profile|Sample Y3 / late GB per year|Content Y3 / late GB per year|Metadata Y3 / late GB per year|
|---|---:|---:|---:|
|Compact 30-day|498.4 / 145.7|648.8 / 187.4|493.2 / 145.6|
|Balanced 90-day|504.1 / 145.7|668.2 / 187.4|494.4 / 145.6|
|Archive lower-bound sensitivity|528.0 / 154.4|789.1 / 231.5|498.5 / 147.1|
|Custom 180-day|513.3 / 145.7|700.0 / 187.4|496.4 / 145.6|
|Custom optional discovery reduction with zero verified share|504.1 / 145.7|668.2 / 187.4|494.4 / 145.6|

Compact preserves the 120-day creator contract and avoids only part of the detail exposure. Balanced costs 5.67, 19.33 and 1.21 GB more than Compact in the three mixes at Y3. The practical choice is therefore based on public history utility and confirmed closure. Archive adds the priced raw signed kind-1 payloads omitted by ordinary history. From days 91 through 120 it prices the share the creator cohort does not hold. Beyond day 120 it excludes the already-priced permanent exception tail. Custom unlimited starts at the same lower bound and can change optional projection independently. Pricing a hypothetical 10% reduction in the recent optional discovery pool reduces custom unlimited Y3 to 526.7 / 787.7 / 497.1 GB. No optional share is verified. Other mixed canonical sources, hot-period archives, the actual optional superseded share and indexes needed for historical retrieval remain unpriced. Archive does not add search or analytics generations, capacity or backfill. The optional discovery sensitivity at 10% verified surviving recent-projection share would avoid 1.37 GB in Y3. Measure the actual independently removable share before using that row. No assumed scope or savings for the broad graph.

At Y3 Balanced current-state stock alone is 279.1 / 205.6 / 305.9 GB. Sampled Y3 storage is 439.1 GB PG, 32.6 GB engine and 32.4 GB extra recovery, with 174.1 GB over the total ceiling. The no-structural late slope includes still-open state, residuals, conventional history, task and recovery costs. The model's `physical_plateau` remains `unproved` for every profile. Storage cost changes only after the actual source, derivative, proof and reader have a bounded owner or a verified reuse contract. The two-clock preview produces local marker exposure. It has no evidence yet for any permanent resource reduction.

## Physical ceiling crossing and permanent growth

Run `python3 -B benchmarks/durable/lifecycle_profiles.py --plateau` for the first modeled ceiling-crossing day, mature growth, years one and three, and stressed restore margin. Day zero is the capacity-model anchor. Crossing dates are conditional workloads. The current stock and pressure observer governs operational decisions. The output scans dates for the first crossover so later logical decreases cannot hide an earlier required capacity increase. Below, all four policies retain the same current graph and price no unverified storage savings.

|Profile at model-base rate|Sample day / Y3 GB|Content day / Y3 GB|Metadata day / Y3 GB|
|---|---:|---:|---:|
|Compact|674 / 498.4|474 / 648.8|686 / 493.2|
|Balanced|659 / 504.1|437 / 668.2|683 / 494.4|
|Custom 180|636 / 513.3|375 / 700.0|678 / 496.4|
|Archive priced lower bound|627 / 528.0|372 / 789.1|677 / 498.5|

Balanced at 1.5× useful rate crosses at model days **401 sampled, 236 content and 425 metadata**. At 2× the days are **272 / 136 / 296**. Those workloads are sensitivities. The short post-reset production measurements cannot validate them as calendar forecasts or authorize more throughput.

At the mature model interval from years nine to ten, Balanced grows **145.7 GB/year** for the sampled mix. Current authority contributes **88.1**, historical effects **13.7**, and unclassified residual **17.0 GB/year**. The remaining **26.9 GB/year** includes protected detail tail, tasks and recovery, and rebuildable and operational pools without verified physical reuse. Content-heavy annual demand is **187.4 GB** with a larger historical-effects and residual share. Metadata-heavy annual demand is **145.6 GB**, with **96.6 GB** from current authority. Choosing Compact instead of Balanced changes modeled sampled three-year stock by **5.7 GB** and leaves its annual slope unchanged. Archive adds priced signed history and remains resource-protected. Moving exact enrollment and correction evidence to scoped creator ownership, bounding historical authority and Meilisearch high-water, and accounting for residual allocation remain essential. PostgreSQL delete or page reuse does not automatically return filesystem space. An indefinitely increasing exact identity/coordinate/edge population requires demonstrated saturation or an explicit owner decision on coverage. Neither is established.

### Allocation after the ordinary window has matured

Run `python3 -B benchmarks/durable/lifecycle_profiles.py --growth-families` to partition the same model into disjoint ownership families. The report prices annual growth after day 180, or after a longer custom window, and checks that every stock column reconciles to the total. For Balanced at the sampled rate, the signed winner and source-version pool accounts for **38.75 GB/year**, current identity state **24.30**, current edges **23.69**, and current lists **1.35**. The first pool includes the existing modeled replaceable-version tail. Historical effects account for **13.71** and residual **17.02**. Ordinary bounded detail and the creator window contribute no continuing growth in this modeled cut, and the protected detail tail contributes **0.80 GB/year**. The model now prices all three separately. Acquisition savings sensitivities affect eligible ordinary detail only.

The remaining **26.05 GB/year** comprises interaction and provenance **3.11**, recent projections **2.63**, census **1.28**, operational and transition **4.19**, search index **5.25**, search task **1.83** and the modeled extra recovery generation **7.78**. Rounding can affect the sum. The priced Archive add-on adds **8.73 GB/year** without enlarging the search retention assumption. Fixed anchor bytes carry no modeled growth. The independent current-generation search rehearsal peaked at **11.050 GB** within its one-time **12 GB** reservation, then released its allocations. This measured transient peak does not change the durable model's prospective recovery-generation growth. [Measured search recovery](first-tranche.md#current-generation-search-recovery--18-december)

At the model's prior observed useful rate (0.98539×), sampled Balanced reaches **497.0 GB in year three** and grows **143.5 GB/year** after ordinary detail matures. Compact saves **5.6 GB** at year three at that rate with the same continuing growth. The 18 December production cut recorded **38,711 net edge inserts less deletes** and **74.31 MB** in additional graph-edge allocation over about ten hours. The claim and receipt relation recorded **128,822 net inserts less deletes** and **14.88 MB** of additional allocated storage. The cuts share a database process and span normal application deployment. They confirm active accumulation independently of the ordinary content window. They are too young to replace the model's mature slopes or price page reuse. No physical savings are assigned to the read-only auditor release, the bounded search fixture or the staged graph path. [Matched catalogue evidence](first-tranche.md#integrated-authority-and-remaining-headroom)

The executable report now distinguishes live durable PostgreSQL and Meilisearch from host stock including an extra recovery generation. The original conservative crossing remains available for comparison. At the sampled mix and reference rate, Compact, Balanced, custom 180-day and Archive model **466.0**, **471.7**, **480.9** and **495.6 GB** of live durable allocation at year three. The **330 GB** live durable ceiling is crossed on modeled days **736**, **721**, **696** and **683** respectively. Content-heavy Balanced reaches the ceiling on day **480**, metadata-heavy Balanced on day **744**, and sampled Balanced at 1.5× useful throughput on day **441**. The host model still prices recovery separately. None of these profiles demonstrates a physical plateau. [Executable profile model](../../../benchmarks/durable/lifecycle_profiles.py)
