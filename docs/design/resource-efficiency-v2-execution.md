# Resource Efficiency & Storage Discipline V2 — execution after schema 175

**Next decision** — [Long-term storage and useful ingestion](resource-efficiency-v2-sustainability.md). The historical execution record below is preserved from [b963f0d](https://github.com/nostrmash/nostrmash/blob/b963f0d8499458916b34b6bee2273c1d8c2fe071/docs/design/resource-efficiency-v2-execution.md).

**17 Dec 2026 Riga · observations UTC, decimal GB/MB.** This public copy preserves the approved sequence and the applicable safety, correctness and recovery gates. The original audits and operator recovery evidence are held with the programme. The live record at the end supersedes the earlier snapshot.

**18 December continuation.** Use the [latest lifecycle execution and release evidence](lifecycle/first-tranche.md#18-december-authenticated-preflight-and-implementation) for exact heads and current funding. The fifteen-family preflight does not fund incompatible recovery or a feed-only intervention. [Configurable policy programme](lifecycle/programme.md#configurable-policy-implementation--18-december)

**Recovery succeeded. Sustainability is unproved.** The 433.67 GB recovered by discarding the corpus earns zero efficiency credit. A bootstrap hold is likely before disk pressure. Keep schema 175, secure continuity, eliminate work before encoding what remains and prove displaced versions actually drain before collecting more.

## Baseline verified before implementation

Use an isolated worktree from fresh main. Recheck release, schema, admission and runtime before deploying.

* **Main** `cfd1bd8041a9e5f9f0057b6d74d5411211ea567c` via #155 includes #189/#194, tree identical to reviewed `188a8c26`. [CI](https://github.com/nostrmash/nostrmash/actions/runs/49909921864), build and performance passed. Keep the digest-verified cache in `.github/workflows/{ci,build,perf,deep-confidence}.yml`. Sparse analytics, coalescing, queue isolation and checkpoint fixes already landed. Compare trees before porting old PRs.
* **Open drafts, all listed checks green.** [#193](https://github.com/nostrmash/nostrmash/pull/193) `815f1d63` [CI](https://github.com/nostrmash/nostrmash/actions/runs/49911613748), build 49911613808, performance 49911613815. [#192](https://github.com/nostrmash/nostrmash/pull/192) `41a6c13d` [CI](https://github.com/nostrmash/nostrmash/actions/runs/49911819079), build 49911819260, performance 49911819037, relay admission 49911819077. Both passed protected and API/WS load comparisons. #192 has routing defects despite green CI.
* **Read-only verification, 16 Dec 22:04–22:24.** PG 18.7 schema 175. Migration ledger matches `migrations/000174_crawl_refresh_retirement.sql` and `000175_drop_legacy_events_content_vector.sql` (SHA-256 prefixes `08574687e064504d`, `f4e541796eb7e6f5`). Partial index valid, `events.content_tsv` absent, heap `24694831` preserved. No rewrite savings. Keep the administrator migrator and restricted API role.
* **Rollout 21:32:42.** Coolify auto-deploys `main` HEAD, `/docker-compose.epoch.yml`. API, ingestor, worker and trust worker healthy on this SHA. Preserve external Meili, epoch Redis prefix and mounts. The admission service and split queue policy were active with a fresh open lease. Ten shared attempts/s, one in-flight write, two ordinary derivation workers. Seven configured `default_v1` plus dynamic Mostro and Shadowbip. Nine healthy checkpoints, seven current-session EOSE.
* **Lookup.** Trusted-only live ingestion. API discovery `prefer_trusted`, no API fallback override or surface preset, hence `open` lookup under `internal/config/trust_policy.go`. Configured relays only. Profile socket 0600 under 0700, API read-only mount, ingestor writer, no worker mounts. Guarded profile persistence active per settings and prior signed proof. No new write probe. Event fallback read-only, core threads local.
* **SGI.** Compact PageRank enabled. Observed successful run #13, 21:26:38 before rollout, 140,691 inputs and 29,533 scores. Keep crawler/permit, trust fetch, author discovery, account observation, qualification, certification, public audience, neighbourhood expansion, Redis rank publication, shadow and historical backfill off. Qualification invalidated, zero observed certificates. Respect #136/#148/#150/#140/#127 and shared #128. SmartFlowSocial eligibility stays held, downstream policy not independently exercised.

## What must fit

Old DB 403.07 GB including 230.74 indexes, Meili 34.97. Weekly DB +26.37 including tracked indexes +14.96, host −32.36. Events 75.18, edges 55.83 (incoming index 27.24), provenance 33.47 (28.82 indexes), claims 23.74, gains 21.90, SQL search 16.68, tags 14.96, profiles 13.67 and note discovery 11.95 GB. Never price new admissions from the mixed-age stock ratio.

**Model anchor 22:06:39.** Available 548.096 GB, PG 0.859, Meili physically 7.564, combined **8.423 GB**, retained WAL 302 MB, sampled scratch zero. At 22:10 indexes alone were 494.91 MB of 866.53 MB PG. Across 28 observer samples 19:50:56–22:06:39, PG 670.26→859.09 MB, Meili 7,549.13→7,563.80 MB, combined **2.16 GB/day** across a deployment, available low 537.19 GB. From 12:56 to 22:21:44 the mixed ramp averaged 2.07 GB/day. Last paired reading **548.04 GB free, PG 882.23 MB, Meili 7,566.23 MB, retained WAL 335.54 MB, scratch zero**.

**Recent mix 21:36:29–22:06:39.** +57.35 MB PG, +3.53 MB Meili (**2.91 GB/day**), 748.29 MB WAL generated. Matching insert cohort still present at readback 2,544 ≈1.41/s or 121k/day. About 22.5 + 1.39 kB allocated and 294 kB WAL per surviving insert including background work. WAL generation is turnover.

1,160 relay lists, 1,096 profiles, 250 contact lists, **22 notes and two reactions**, 14 others. **1,553 (61%) queued for supersession.** Dynamic relays first on 697 relay lists, ten profiles, one contact list and no notes/reactions. First does not establish exclusive supply.

### Capacity sensitivity, no candidate savings

Let `d` be days from the sample, `r` the multiplier on surviving insert rate at unchanged mix. Use the longer observer interval's disjoint, rounded GB/day including all forks/indexes/TOAST. `w(f,h) = min(d,h) + f × max(0,d−h)`. After initial accumulation assume freed pages start being reused and some current sets grow more slowly. `f` is the remaining **allocation slope**, never a deletion rule.

```text
PG + Meili GB = 8.423 + r × (
  0.79 × w(a,2)   + 0.47 × w(b,30) + 0.11 × min(d,35)
+ 0.16 × w(c,30)  + 0.63 × w(e,90))
```

In order, events/claims/relays (.42/.17/.20), edges/latest lists/profiles (.36/.02/.09), gains/losses, physical Meili, residual PG (SQL search .023, feed/discovery .077, queues, receipts, trust, census, history and catalog). Assume two days to purge and reuse pages (optimistic for secondary sightings), 30 to slow winner growth and reuse engine space, 35 to stabilize detail, 90 to slow residuals. All breaks and fractions are assumptions.

| Scenario · inserts/day · assumed a/b/c/e | 30d | 90d | 180d | 365d | Later GB/d | >330 day |
|---|---:|---:|---:|---:|---:|---:|
| Strong reuse · 121k · .30/.15/.25/.20 | 57.7 | 116.9 | 159.6 | 247.2 | .47 | 540 |
| Planning · 121k · .50/.40/.60/.35 | 62.2 | 141.3 | 222.2 | 388.6 | .90 | 300 |
| Restored · 182k · same fractions, r=1.5 | 89.0 | 207.7 | 329.1 | 578.7 | 1.35 | 181 |
| Weak reuse · 121k · .80/.80/.90/.70 | 68.8 | 176.3 | 319.6 | 614.3 | 1.59 | 187 |
| No reuse · 121k · all slopes continue including detail | 73.2 | 202.8 | 397.2 | 796.8 | 2.16 | 149 |

Beyond limits is unmet demand. Restored volume matches old 181k daily valid outcomes only in magnitude. More useful notes may cost more. The planning case adds **145 GB event/claim/relay, 77 GB graph/profile, 4 GB gains/losses, 37 GB Meili and 117 GB residual** in year one. This would cross the roadmap's 16 GB claims and 28 GB Meili planning shares around days 186 and 193, well before 330. Measure the residual, especially history surviving expiry. To fit year one after day 90 requires ≤0.686 GB/day, **24% below** the planning tail. Every lasting 0.1 GB/day adds 36.5 GB/year. No positive linear tail is perpetual steady state. Even eliminating the entire estimated 33 MB/day in P2 for a year would save only 12 GB gross against a 59 GB gap. Give it zero advance credit.

### Operating decision

* **Hard invariants.** Preserve signatures, ordered tags, exact attribution, winner/cursor order, idempotency, reversal, retry, deletion barriers and recovery together. Keep the 100 GB physical reserve, 330 GB normal ceiling and existing WAL/temp, lease, queue and SGI interlocks. The separate 480 GiB DB pressure governor misses other host usage.
* **Planning estimates.** 644.97 formatted less 26.26 unavailable leaves 618.71 GB usable. The provisional 408.71 deducts 100 reserve, 35 OS/images, 10 Redis, 15 WAL/temp, 35 deployment/recovery and 15 bursts. Actual occupied space outside PG database + Meili ≈62.19 GB including retained WAL. Allowing all three incremental peaks on top gives `548.096 + 8.423 − 100 − 15 − 35 − 15 = 391.52` GB, about 381 GB at sampled trough. No authority to spend the difference above 330. No evidence that a full local second copy fits at maturity.
* **Per operation.** Use V2 §0.2. From lower of current and comparable trailing low deduct reserve, adverse growth over ≥7 days through recovery, distinct concurrent commitments and abort/drain. Require strictly more left than worst incremental forward or recovery peak including coexistence, builds, WAL and scratch. Count each allocation once. Stress at least `7 × 2 × 2.91 = 40.74` GB growth or higher measured decline, plus unrelated growth where separate. One heavy operation. Unknown inputs block that operation.
* **Temporary checkpoints.** The observer tests free less 5 GB committed against 100 + 1 GB work, and PG+Meili + 1 against 330. Its 15 groups omit some receipts, purge queues, trust, census and attributes. Limits below apply **before** any new approval. Recompute at handoff.

| 22:06 MB | Actual + reserved | Actual warning / hold | Action |
|---|---:|---:|---|
| Edges | 206.57 + 350 | 400 / 650 | At 419 MB/day review in ≈11h, hold in ≈25h |
| Events | 180.04 + 160 | 590 / 840 | Keep text keys |
| Claims | 67.28 + 40 | 710 / 960 | Retain **167** engineering review, record deferral. Hypothetical #156 extra `max(230, 3.25 × actual + 40)` ≈259 MB. Reprice only on reopening |
| Meili | 7,563.80 + 30 | baseline 7,509.438 + 250 less drain → 7,729.438 hold | 165.64 left, ≈24h at short slope |
**After two representative weeks**, review replacing bootstrap caps with the lower of approved family budgets (roadmap, “Focused admission”) and affordable coexistence for committed changes. Assign all PG bytes once and meter physical Meili separately. Review at ≤30 days to a limit. Block expansion at ≤7 days. No automatic promotion.

## Storage contracts for this release

Authority is `internal/config`, `internal/worker/runtime`, `internal/jobs/*retention.go`, `internal/maintenance/schedule.go` and `internal/store/retention/queries/retention.sql`. A TTL bounds eligible rows only if the sweep finishes. PG usually reuses freed pages.

| Owner and family | What must survive and what is bounded | Decision |
|---|---|---|
| Ingest / canonical | Signed originals, winners, trusted notes and exempt linked replies can grow indefinitely. Hourly displaced versions after 24h **residence**, 2k batches. Selected untrusted kinds daily after both 14d clocks with nonempty snapshot and exemptions. Engagement 32d, gift wrap 48h, processed kind 5 raw 14d, NIP-40 expiry +24h, bridge cleanup every 10 min. Missing-target deletion ledger 30d daily, stored targets protected. | Keep exact kind, job, tie and reversal checks, tag positions and deletion decisions. No generic expiry or assumed relay replay. |
| Ingest / provenance and statistics | First sighting follows canonical, non-first 30d every 6h in 5k batches. Claims by event/projection persist with source. Only absent-source claims older than 1h swept every 6h in 5k lexical pages. | Preserve earliest correction, URL ties, application evidence and independent replay. Only omit provably empty future work. |
| SGI / current graph and history | Current list, witness, both edge directions and winning time order. Pair-deduplicated gains 32d from insert every 6h, 20k batches. Latest loss per pair pruned at 35d in daily analytics. Gains drive rising and Primal paging without date filter. | Preserve legacy daily facts, receipts, fingerprints, unread and seen evidence beyond detail. Current edges cannot recover transitions. |
| Analytics / profiles | Identity, first seen, moderation, verification, probes, author hourly/daily buckets, topics and corrections lack a common expiry. Idle account cleanup off. Some 7/30/90d views need facts beyond raw expiry. Daily rollup prunes selected census, kind/client/group/live-chat author and zap participant detail at 35d. | Preserve aggregates and exact distinct inputs together. Mark reset gaps and failed days unknown. Never sum overlapping distinct counts or recompute carried totals from surviving notes alone. |
| Discovery and feeds | Author recent 90d, target 200/author every 6h. Cap checks only 500 offenders among latest 5k touched within 7d. Discovery stats per retained item, trust overlays age by projection time (24h trusted, 6h other, hourly 2k). | Check older offenders for starvation. Keep separate feed eligibility, notification semantics and profile repairs. Narrow unused overlay creation only. |
| Search | SQL triggers and stored vector serve broader fallback and ranking. At 30d trim old note text to 280 characters, scan orphans every 6h. Meili full note stream 14d, prune every 6h, incremental IDs can reintroduce older items. Note prefix 480 runes, about/generic 280. Named profiles, one live activity per address. | Rebuild with settings, generation, eligibility, sources and retry checkpoint. Keep SQL for exact/outage paths. Track tasks and physical allocation separately. |
| Worker / transient | Successful/dead jobs 6h/168h, 20k batches every 15 min. Invalid payload trim 7d, row 30d. Profile, author, search and relay repairs persist until resolved. | Keep leases, versioned acknowledgement and re-mark. Check single-pass limits (2k expiry, 500 invalid per hour). No proved sustained deficit yet. |

## Selection decisions

Use V2 §16's linked runs and the roadmap's paired fixtures. These costs overlap. None enters the forecast. Revisit at the 30-day family review only on the following triggers.

| Decision and owner | Economic test and reason |
|---|---|
| **Keep signed JSON and text keys** · canonical #160, #161 | Removing binary conversion still gave 4.686→3.744 MB aged, but 32-event concurrent batch p95 2.60→3.12 ms and bulk 67.7→84.3 ms. Reconstruction on raw reads and packing on every write remain. Require a profile showing avoidable serialization outside the signed path first. Migration 175 already removed the vector. Tag omissions 0/72 and 20/221 (all kind 7) do not justify widening replay risk. |
| **Keep exact indexes** · DB | Shorter canonical author/kind/time path ≈269k scans, longer ≈1.9M. Claim age index 108 despite lexical sweep. Counters do not identify queries. Require material aged bytes and traced admin, FK and cold recovery consumers before any hosted absence test. |
| **Keep independent claims** · derivation #156 | Codes saved 11.1% allocation, 6.7% WAL. Cold retention improved 784→706 ms but reused 5k pages 21.74→26.46 ms (≈63s extra per 67M-row pass), cold worker 9.52→11.03 ms. Rare cold starts alone are cheap. Repeated probes and writer cutover are real. Prefer P2. Reopen only if prepared point reads and one existence probe per event within an exact lexical page solve both tails. |
| **Keep graph layout and fillfactor 90** · SGI #164/#191 | 8,914/8,992 edges persisted across sampled edits. A new winning ID/time changes evidence and sort order. `projection_replaceable_lists.go` narrows dirty targets but replaces all edges (≈596k inserts/443k deletes). Equal winner can repair. Keep locks, statement triggers and bulk replacement (5.03s/501 MB WAL vs retained updates 10.48s/753 MB). #164 binary fixture 52.50→36.55 + 0.28 MB, joined sort loses direct deep seek. Require indexed exact order, real hub cursors, witness recovery and SGI review. At 70, −11.4% aged and −27.6% WAL cost mixed replacement p99 6.44→9.93 ms plus cursor spikes. 80 grew allocation. No retest without changed contention evidence. |
| **Keep URL keys, existing no-op paths and relay analytics** · ingestion #159/#168/#166 | Dictionary 1.901→1.622 MB but seen-on p95 487→646 µs. A small absolute cost repeated in user reads, separate from cheaper text writes. Ordinary duplicate WAL −21.6% isolated became −0.13% mixed with +10.17% hot p99. Cached path also missed. Analytics scratch −5.8% including staging. Reopen only on changed useful mix or removal of the staging itself. |
| **Keep full-page writes, compression off** · DB #195 | Two segments had 78.6% full-page image bytes, different dominant writers. LZ4 graph WAL 275.79→172.73 MB but profile repair p95 17.52→20.39 ms. Internal +2.87 ms matters when profile age already holds intake. Consider graph-local compression only if repeated checkpoint windows show a WAL bottleneck and privileges already permit it. |

## Ordered work packages

Use paths relative to the repository or the named package under `internal/`. No DDL, copied relations or draft migrations. P1 protects continuity, P2 is the first efficiency release. Start P4 observations immediately. P3 and P5 need no storage migration.

| Rank | Expected benefit | Confidence / effort | Urgency |
|---|---|---|---|
| P1 | Avoid near-term admission stop, preserve rollback | High safety value / small–medium | Before next release and fence |
| P2 | Fewer durable claims and repeated writes, cheaper search sync | High correctness plausibility, medium savings / small | Every new event |
| P3 | Complete bounded local-first hydration | Medium / medium | Product gap, no migration |
| P4 | Prove displaced versions drain, protect history | High diagnostic value, savings conditional / small then medium | First eligible cycle |
| P5 | Avoid creating out-of-window candidates | High read-scope confidence, deferred benefit / small | Before 30-day cohort |

**Shared gates.** Reuse hosted CI/PG18, Go integration/race, protected performance, build, WS/API and relevant Compose checks. No Mac DB, Docker builds, dumps, large artifacts or SmartFlowSocial runner. One manifest per exact control/candidate tree with actual tests, fixture seed, ceilings and negative results. Follow `docs/testing.md` on main. Fail any silently skipped PG suite. For optimization reuse one disposable harness, ≥5 alternating pairs per cold/warm class, ≥3 aging sequences for storage, target ≥10k observations per critical class, paired 95% intervals, concurrent retention, checkpoint and restart. Reuse unchanged evidence. Rerun a diagnosed failure or changed path only. Defer inconclusive results.

Apply V2 §11 and stricter existing SLOs. K requires zero unexplained differences including failure, cursor, visibility, replay and restore. Predeclare W ≥20% target WAL reduction with fewer writes, C ≥15% CPU or read I/O, or S ≥10% aged allocation reduction plus ≥1 GB net or ≥0.5 GB/week verified. Measure affected and whole-service units. p95 ≤1.05×, p99 ≤1.10×, throughput ≥0.95×, freshness/drain p95 ≤1.05×, other costs ≤+5%, no error/timeout or search quality loss. K, denial, peak, recovery and service checks for safety/functionality. No waiver.

**Release and abort for each.** Review independent commits at G1. Merge triggers production. Require G2 authority, positive worksheet, verified recovery, alert delivery, pinned running app and edge for rollback, no competing deploy, pending migration, stalled drain or hold conflict. Verify each role's SHA, schema, mount, settings, lease, queues and SGI flags. Smoke signed Native/Primal event, thread, WS EOSE, provenance, search retry, Explorer and SmartFlowSocial. On unexpected delta, stale safety sample or budget breach stop rollout/new dispatch per V2 §§0.5/14, preserve accepted work, disable affected opt-in, restore reviewed config and last compatible images through Coolify, verify drains and repeat smoke. Never undo durable facts or 175.

### P1 · Secure the next release and price the transition

1. Finish #193 with `scripts/ops/inventory-release-images.py`, tests and `docs/operations.md`. Pass every full current, rollback and staged ID with repeated `--retain-image`, including edge. Test moving tags even with unchanged ID sets, shared layers, stopped containers and missing pins. Verify tag→ID and digest before/after. Pin before rolling tags change. Current app/edge `b4546a5e1a85` / `8802f2c6b591` (full IDs in V2 §16), prior `3b1e470` source only. No pruning. Only 665.6 MB previously verified, exclude unexplained 9.41 GB. Use inventory before first merge. Bundle compatible ops changes.
2. Extend `scripts/ops/observe-continuous-ingest.py` and `test_observe_continuous_ingest.py` with one explicit continuous-only budget version. Preserve defaults (lower of affordability or 1 GB per family, 250 MB Meili growth), bootstrap checker and fail-closed lease in `internal/ingestor/runtime/continuous_admission.go`. Reject unknown versions, partial budgets, relaxed drain floors, wrong epoch/mount/cluster/Meili path and stale inputs.
3. **Proposed fixed transition budget B**, reviewed after seven days. Calculate once, record the exact bytes with the approval. No automatic increase or baseline reset.
   * For each formally deferred family use `min(affordable, 7 GB, max(current cap, round up to 0.25 GB(actual + reserved + 14 × daily slope)))`. Use the higher positive matched 30 min or ≥2h slope in GB/day. The 14 multiplier covers seven days at twice that rate. Keep old limits without evidence or pending a structural decision. Edges 0.207 + 0.350 + 14×0.419 ≈6.42 → 6.5 GB. Keep ≥350 MB each for graph edges and history. Preserve all remaining reservations.
   * Meili growth ≤3 GB from original baseline including ≥30 MB drain (0.054 + 14×0.169 + 0.030 ≈2.45). Combined PG+Meili including summed commitments <55 GB (8.423 + 40.74 plus margin). Check physical and 330 GB limits using at least the larger of aggregate drain and 1 GB. Reject any unfunded case.
   * Keep the 750 MB review crossing. Warn at 75% or ≤48h to a hard stop, hold at any limit. Day seven is a review, no new time-triggered outage or escalation.
4. Shadow without publishing. Test exact boundaries, stale samples, WAL reset, clock changes, publisher races, observer death, abort overshoot and queue recovery. Preserve 15s expiry, <8 GB retained WAL, <27 MB/s generated, <1 GiB scratch, runtime 64 MB temp limit and `continuous-ingest-queue-policy.json` (high/low/seconds foreground 10/5/20, search 20/5/20, author 10/5/240, profile 100/20/240, three healthy samples). Preserve qualification denial.
5. G2 ships inert tooling. Separately with B archive unit/script/budget hashes, hold and drain, verify shadow and alerts, atomically install for one publisher, verify denial, renewal and consumption. Restore prior files under hold on drift or missed renewal. Stay held if old caps are exceeded. Done on rollback and denial proof plus readback or explicit pending B. No application savings claimed.

### P2 · Omit empty work before touching storage

Use independent commits, one mixed workload. No dependency on B. Leave #156/#159/#161/#168 out.

1. `internal/derivation/projection_tag_enrichment.go` and `projection_ecosystem.go`. Use signed raw tags from `handlers_helpers.go`. Parse once, always repair self labels. Before `claimStatDeltaTx` for `tag_enrichment` only, return if **all** potential inputs are absent (no `l`, no applicable `emoji` for 0/1/7, no `e`/`p` third field containing `://`). Keep claims on ambiguity, any possible effect or missing language context. Never use mutable state. Freeze this predicate per projection version. Future parser expansion needs explicit replay semantics.
2. In `recordAuthorFirstSeenTx` update on conflict only `WHERE EXCLUDED.first_seen_at < author_first_seen.first_seen_at`. Preserve equal-time ID and earlier correction. 35,901 of 36,489 updates HOT at 22:23, so measure WAL. Keep absolute profile repairs and conditional acknowledges despite ≈125k updates on ≈13k stock. Skipping dirty marks during a claim loses concurrent re-marks.
3. In `internal/meili/sync_load.go` remove generic note/profile UNION branches from `loadSearchDocumentsForBatch`, `...ForNote`, `...ForProfile`. Keep hashtag and identity-token paths. `sync_api.go` loads dedicated documents and `client.go` → `index_trim.go` discards these generic rows. Preserve relay, popularity ≥2, rare cleanup, full sync, deletes and `internal/derivation/meilisearch_claim.go` retries. Fewer reads, zero direct engine disk saving.
4. **Profile regression fixture only.** `handlers_profiles.go` locks and checks the authoritative winner. `projectProfileFieldsWithVersion` selects newest raw kind 0 before its transaction and replaces identities without that check. In 512 recent inputs aged ≥60s, 110/209 profiles were displaced at observation, zero current metadata-time mismatches. Force a late worker, tied ID and deleted winner. On divergence isolate a fix using `canonical_authority.go` under the same coordinate lock with same-transaction tags and verification. Keep it separate for identity review. Do not skip identical `profiles_latest` updates blindly. Migration 036 refreshes SQL search freshness and popularity on update.

**Acceptance.** In 2,000 recent events, 10,077 claims included 2,000 enrichment, **1,865 without a potential input**. ≈18.5% fewer rows at that mix. At 67.1 MB/232,555 claims ≈289 B each, ≈33 MB/day gross before purge or reuse. No guaranteed S pass. Register W for enrichment per processed bundle and separately first-seen per observation, C for DB read I/O per incremental sync. Check total mix and aged slope. Test malformed/empty/namespace tags, language delay, replay, parallel old/new writers, corrections, delete/reinsert and daily totals. Require identical nonempty ledger, only enumerated empty omissions, identical posted tasks/results and outage recovery including re-mark during claim. Stop on any consumer needing an empty marker or failed gate. G2 ships passing parts together. Old binary can recreate harmless empty markers. Done on parity, measured target and retry smoke.

### P3 · Complete #192, then reuse it for a bounded thread miss

1. Fix routing first. `internal/api/handlers_events.go` calls `internal/query/event_thread_provenance.go` which constructs fallback **without** `guardedLookup`. Meanwhile `event_fetch.go` wires it into generic `GetEventByID` used by `search_service.go`, `note_page_service.go`, Primal profile and broadcast. Use one explicit direct-miss helper in Native provenance on local `ErrNotFound` and the Primal direct handler in `internal/api_primal/handlers_events.go`. Keep generic/nested/batch calls read-only in this configuration. Preserve other-kind fallback and local error handling. Add route spies for allowed and denied callers.
2. Keep `NOSTRMASH_EVENT_ADMISSION_ENABLED` default off. Persist **public kind 1 only** at both ends. Reuse `internal/app/api/run.go`, `relaylookup/client.go` observed exact IDs, `hydration/profile_admission.go` private `/event`, `ingestor/runtime/runtime.go` and `ingestor/live/processor.go`. Require configured TLS source, matching subscription, signature, ID, kind, receipt time and visibility. Keep `live/gate.go` trusted roots and local-target reply rules. Check moderation, tombstones and expiry before persistence. No API SQL writer or checkpoint advance.
3. Distinguish admitted, duplicate, policy refusal, blocked and unavailable. A blocked reply can return nil and API can return raw on a socket error. Acknowledgement alone cannot prove storage. Verify earliest genuine attribution, one derivation and durable search retry for ordinary inserts. Respect compact replies with suppressed sightings. Preserve permitted transient read-only results on write refusal or outage. Never expose blocked/deleted data or fabricate provenance.
4. Add a default-off thread option dependent on event admission. Explicit entry points in `internal/api/handlers_threads.go`, `internal/api_primal/{handlers_events,primal_cache_dispatch_feed_thread,primal_v1_feed,primal_thread}.go`. In `internal/query/thread_service.go` cover `GetThread`, `GetThreadWindow` and initial `GetThreadView`. Share **one ID per external request** across internal pages, no cursor or offset. Try missing focus else nearest reported missing ancestor once, then reread locally once. Preserve partial/miss, reply order, comments, pagination and eventual consistency. No recursive lookup or reply crawl. Apply `fallback_policy.go` with `thread_completion`. Leave trusted-only fallback denial intact if configured. Never relabel a thread miss as direct.
5. Keep two concurrent API lookups, three configured relays, 256 KiB/frame, 1 MiB/relay, one attempt ≤2s including socket (≤750ms when strict). Shared profile/event receipts at 10% (1/s, burst three) **inside** ten attempts/s and one write. Classify 43 failures in 724 observed hydration attempts before enabling. Extend `internal/ingestor/runtime/profile_admission_rehearsal_test.go` and Compose checks for stale lease, wrong UID/relay/ID, saturation, cancellation, gate denial, deletion, duplicate race, restart, search outage and repeated local hit. Measure WAL and retained bytes per new ID, hit/miss tails and profile interference separately.

**G2 ships disabled.** Verify API/ingestor-only bindings and defaults. With C canary direct, then with D thread, one flag at a time. For each allow 15 minutes under existing limits with approved signed fixtures. Require observed miss → durable read → repeat local, negatives and drain. End the canary with flags off unless C/D explicitly permit continued operation on success. On scope leak, starvation, false success, stale lease or breach disable thread then event immediately. Preserve profile socket and admitted facts. Done on tested rollback and independent disposition for each.

### P4 · Verify retention throughput and repair only proved deficits

1. Follow #153/#188 and deployed loops. `handlers_replaceable.go` queues losers, a trigger queues displaced winners. At 22:23, 34,478 queue inserts, zero deletes. No 24h resident in earlier 2k oldest-by-authored-time sample. Expect first eligibility around **17 Dec 08:59:55 UTC** plus hourly scheduling. At sample mix ≈74k queued/day or ≈3.1k/hour if sustained. This is the most important storage test.
2. Use existing metrics, schedules and bounded keysets per roadmap limits (read-only, 2s statement, 150ms lock, ≤2k per page, no spill). Record entrants, newly eligible, scanned, removed, protected by reason, elapsed, last success, oldest eligible lag, missed cycles and physical reuse. No heap counts or raw exports. `jobs/retention.go` repeats saturated chunks after 100ms. Hourly 2k, six-hourly 5k/20k are batch sizes. `jobs/search_docs_retention.go` and `store/retention/orphan_scan.go` advance on scanned keys. Persisted schedules set next due **after completion**. At 67M claims, pauses alone cost ≈22 minutes per full 5k-page pass. Keep exact cursor, grace, age recheck and atomic reversal of affected counters.
3. After two overdue cycles with rising eligible debt or timeouts, identify the bottleneck. `PurgeSupersededReplaceableEvents` bounds final candidates but unqueues winners without a limit and reports neither those nor gone IDs. If dominant, page the queue before joins using migration 114 index `(created_at,event_id)`, 2k rows, fixed high key per pass. Process disjoint winner/gone/eligible sets atomically. Continue on full **scanned** page with last scanned key, restart from beginning next pass. Preserve winner/tie, address, 24h residence, pending/running/dead 7d and relay repair. Exclude scoped crawl rows pending SGI. Regenerate sqlc, adapt `events_retention_replaceable.go` and `jobs/replaceable_retention.go`. Otherwise retain current SQL.
4. Check `projection_ecosystem_rollup.go` yesterday-only marker before short-lived provenance disappears. Alert on missed 90s transaction while sources survive. In `projection_follower_gain_events.go` newer loss updates `lost_at` but leaves first `created_at`. `projection_analytics_rollup.go` prunes by the latter while `api/handlers_author_analytics.go` reads 7/30d by the former. Reproduce loss day 0, regain, loss day 34, sweep day 36. **SGI fixture only overnight.** Recommend refreshing server retention time only on strictly newer accepted loss after SGI confirms field ownership. No renewal on replay, gain dedup change or invented history.

**Done** on measured pass/debt or explicit next eligible timestamp and executable fixtures. For a proved paging fix require identical survivors, cascades, counters and rollups, sparse protected prefix, late arrivals, locks, restart, bounded peaks and catch-up faster than entrants. G2 only after separate data-owner review. Revert worker on stalls or regressions. Stop purge on incorrect eligibility. Deleted facts require verified recovery.

### P5 · Stop recreating out-of-window discovery candidates

1. `internal/store/read/parity_discovery_trust_projection.go` filters `n.created_at`. `parity_note_discovery.go` accepts only 24h, 7d, 30d for notes and long form. Both writers scan all ages. Unchanged rows expire then become insertable again. Old overlay 6.887M rows/5.183 GB, successive refreshes 5.835 GB vs 20.14 MB WAL. Only 133/747 sampled old notes under 30d (#160 `benchmarks/storage/pre-reset-observations.md`). This proxy cannot price savings. All 197 current sampled notes inside 30d. Negligible immediate benefit.
2. In `internal/store/trust/trusted_discovery_projection_tx.go` and `internal/derivation/projection_trusted_discovery_candidates.go`, constrain both note insert-selects to `n.created_at >= floor(extract(epoch from now()))::bigint - 31*86400 AND (existing.event_id IS NULL OR …)`. Use the same inclusive 30d + 24h margin, group **all** change predicates. Keep parent cleanup, eligible TTL, no-op detection, projection state/version and stale fallback. Let existing sweeps age out excess. No bulk delete, note-stat or profile trim. Defer #165's universal delta publication (full-change passes slower with more WAL). Reject the separate read-time author join (8.95 MB→27.3 kB WAL but warm ranked reads 2.51→5.31 ms).
3. Test 30/31d boundaries, clock skew, ties/offsets, language, spam, score/hop and version changes, empty/stale snapshots, refresh→expiry→rebuild, missing parents, lock contention and stop/restart. Preserve ranked hashes, readiness and all eligible results. Verify `internal/api/admin_status.go` reports real candidate count and document its narrower population. Stop for any wider reader, eligible hole or unsafe clock. Require W per complete aged refresh/sweep cycle including unchanged and high-change cases. Count scans and lag even if few writes. Ship both writers together via G2 with trust maintainer review. Roll back to prior writers and allow scheduled repopulation within budget. Done on parity, no reinsert of aged-out rows and measured benefit.

## Approved decisions on 17 December

- A authorizes ordinary recoverable schema-175 application releases under G2 and existing recovery arrangements.
- B authorizes the fixed continuous-only transition after funding, shadow, rollback, denial and alert verification. The lease configuration switch may proceed autonomously. The 100 GB physical reserve, 330 GB normal durable ceiling, 7 GB family maximum, original Meili baseline and 3 GB increment, and 55 GB combined transition ceiling all apply. Keep existing reservations and safeguards.
- C authorizes a separate 15-minute direct public kind-1 canary after correctness gates. Continue on success or revert to read-only on failure.
- D authorizes a separate first-page thread canary after C. Allow one exact ID under existing trust and writer rules. The two switches permit independent rollback.
- E preserves every historical and product boundary. Prepare isolated fixes for demonstrated identity and follower-loss defects. Any change to purge eligibility, new product retention or SGI activation requires further approval.
- A lighter tier applies to reversible statement and projection changes. Use targeted integration, paired hosted evidence and the full repository checks. Keep the existing acceptance thresholds and the full protocol for physical layout and consequential retention work.

## Delivery and later verification

* **Delivery.** Begin with P1 and P4, then P2 and P5 with independent commits, then activate P3 through C and D. Run P2 and #192 route fixes while checks run. Finish the one-ID thread path behind its switch, P4 fixtures and P5 paired change. Use small independent commits and one compatible integration run per releasable tree. Release validated work under A without waiting on P3, aged data or a policy switch. No live guard change or feature activation without its separate decision. Leave one short results table with SHA, checks, accept/reject/defer, live flags, remaining GB/time, next due UTC and owner. No branch cleanup or new experiment backlog.
* **At 24h and next due pass.** Operations checks drain, hold time by cause, coverage gaps, WAL generated/retained, physical lows and recovery pins. Data owners check first eligible purge, orphan pages, daily marker, PageRank, search recovery, repeated local hits and rollback alarms. Repeat at each family's actual maturity.
* **Days 7 and 14.** Compare two matched weeks with ≤5% missing data. Reconcile all PG bytes including residual and indexes, Meili, host overhead, WAL/temp, live/dead tuples, reuse and restore peaks. Report useful distinct notes/engagement, winning metadata changes, dynamic exclusive after secondary arrivals, hydration resolutions and cost per useful outcome by lane. The 12/s trial moved 9.28→11.56 attempts/s but only 1.43→1.51 valid/s. Retain seven configured plus two dynamic, 10/1/2. Only propose a single-variable canary if coverage is missing, queues drain, normalized durable cost fits and seven-day safety survives. No autonomous increase.
* **Days 30/90.** Fit observed survivor curves by kind and age, 14/30/32/35/90d sweeps, aged index split, search coverage/fallback and discovery recreation. Recalculate 365d and reopening triggers. If a 330 GB breach stays inside a year, quantify the gap by owner. Keep expansion frozen and price lower live attempt rates against missed winners, notes, engagement and checkpoint gaps before proposing any coverage cut. Keep supported history until an explicit product decision. Engineering finishes on tested dispositions. V2 §18 remains open until sustained net savings and recovery are demonstrated.

## Content-heavy capacity sensitivity

A 2,000-event latest-first sample after P1 at schema 175 included 794 profiles, 779 relay lists, 185 contact lists, 103 notes, 68 reactions, seven reposts and three zaps. There were 1,157 queued for supersession across those seven groups and 39 among other events. The sample is clustered in time. Compare it with the older block sample before treating either as a steady-state mix. [Pre-reset measurements](https://github.com/nostrmash/nostrmash/blob/cf59148b63b28394f5f8e76717fdeaeb4ebcda32/benchmarks/storage/pre-reset-observations.md)

| Kind | Live mean raw/content bytes | Live claims / tags / sightings | Old raw/content bytes | Assumed mature mix |
|---|---:|---:|---:|---:|
| Profile | 1,009 / 618 | 5 / .05 / 1.27 | 839 / 331 | 18% |
| Note | 768 / 180 | 7.95 / 4.04 / 1.41 | 929 / 391 | 30% |
| Contact list | 7,272 / 25 | 5 / 0 / 1.18 | 10,962 / 80 | 10% |
| Repost | 1,096 / 659 | 6 / 3.14 / 2.14 | 706 / 264 | 10% |
| Reaction | 627 / 3 | 6.99 / 2.78 / 1.24 | 647 / 3 | 12% |
| Zap | 1,561 / 0 | 8 / 2 / 1.00 | 1,634 / 0 | 6% |
| Relay list | 501 / 0 | 5 / 0 / 1.72 | 541 / 0 | 12% |
| Other | Mixed | Mixed | Mixed | 2% |

Use 9.25 GB starting PG+Meili and 121k/~182k inserted events per day. For each kind in table order multiply cohort inserts by indexed canonical kB **3.2/3.8/13.4/3.1/2.8/4.0/2.6/4.0**, including payload, tuple and exact indexes. Add .354 kB per claim, 1.456 kB per sighting, .345 kB per tag (tags/event 0/3.7/0/2/2.9/2/0/2 from old sample with a mixed estimate), and non-tag auxiliary kB .4/2.6/.4/1.2/1.2/1.5/.3/1.5. The latter covers references, SQL documents and feed projections, excluding history. Use the live means for claims and sightings, with 1.4 sightings for rare zaps and five claims/1.5 sightings for other. Budget priced allocations include indexes. Old relation averages and canonical/auxiliary prices are assumptions, not measured per-kind physical sizes.

Apply the defined allocation function `w(f,h)` to indexed canonical, claims, one first sighting and auxiliary rows. Use .35/2d for replaceables, .80/14d for notes, .12/32d for engagement and .60/35d for other. Price additional relay observations with .10/30d. These fractions reflect uncertain reuse and retention. They authorize no expiry. Meili adds 1.4 kB per profile with .60/30d, 2.8 kB per note with .15/14d, and .04 GB/day with .40/30d for other indexing and churn. Graph/current profiles add .46 GB/day with .40/30d. Transition detail adds .11 with .10/35d. Remaining analytics, receipts, operational and durable history add .83 with .45/90d, up from roughly .53 before compensating for content-heavy mixes and excluding separately modeled projections. Keep host reserve, recovery peaks and WAL turnover outside PG+Meili.

| Scenario | 30 days | 90 days | 180 days | 365 days | Later GB/day | >330 day | Required post-90 reduction |
|---|---:|---:|---:|---:|---:|---:|---:|
| Current profile-heavy planning mix | 62.2 | 141.3 | 222.2 | 388.6 | .90 | 300 | 24% |
| Profile-heavy at 1.5× | 89.0 | 207.7 | 329.1 | 578.7 | 1.35 | 181 | 67% |
| Content-heavy at 121k/day | 84.2 | 183.5 | 289.6 | 507.7 | 1.18 | 215 | 55% |
| Content-heavy at 1.5× | 121.7 | 270.6 | 429.7 | 756.9 | 1.77 | 124 | 88% |

For the content-heavy 121k case, year-one increments are 85 GB canonical, 48 claims, 34 relay, 50 auxiliary/SQL, 20 Meili, 75 graph/profile, eight graph detail and 177 residual/history. Use these as budgets to test, with no credit for the reset or candidate savings. The largest uncertainty is the enduring contribution of historical rows and their indexes. After the first purge and at 30/90 days, measure these cohorts across age and by author, preserve exact irreproducible facts, price a sufficient-rollup design only where readers demonstrably agree and quantify the coverage cost of slower intake. If the measured post-90 residual growth alone exceeds the content-heavy 1.5× allowance of .216 GB/day, keep throughput at its approved limit. Bring the owner explicit choices for lower admission, narrower rebuildable materialization or a reviewed historical detail contract with measured reconstruction and compatibility. Begin with the current-rate allowance of .686 GB/day and the actual mix.

## Implementation ledger

| UTC | Work | Evidence and state |
|---|---|---|
| 17 Dec 07:14 | P1 funding | 573.52 GB trailing short-window low and 9.240 GB PG+Meili at 07:14. Used the more conservative 537.185 GB prior observed low and 40.74 GB adverse weekly growth, plus 15 WAL/temp, 35 deployment/recovery, 15 bursts, 5 host commitments and 1.680 family/Meili commitments. More than 324 GB remains after the 100 GB physical reserve and those allowances. |
| 17 Dec 07:19 | P4 before eligibility | 62,241 queue inserts, zero queue deletes. All 2,000 inspected oldest-by-authored-time rows were protected by residence. Oldest source first seen 16 Dec 08:59:55. Standby for first eligible pass after 17 Dec 08:59:55. |
| 17 Dec 07:22 | P1 observer | 21 targeted tests and exact hosted CI/build/performance passed. Shadow renewed after the three healthy observations. Live ingestor denied after the prior lease expired and resumed under the new publisher. 1.680 GB aggregate drain. 07:21 sample PG 1.616 GB, Meili 7.632 GB, free 573.561 GB, retained WAL .386 GB and zero visible scratch. |
| 17 Dec 07:23 | P1 alerts | Existing Alertmanager route accepted the check with the configured Telegram receiver. Ten-minute alert timer routes projected runway warnings and the 48-hour advance review notice. Review by **24 Dec 07:14:40 UTC**. The first actionable review notification is due 22 Dec. |
| 17 Dec 07:24 | P1 app release | [#193](https://github.com/nostrmash/nostrmash/pull/193) merged as `e7aaa611695e00d84f590ef133035ba929a64288`. Coolify auto-deployed main. Four healthy app roles, matching schema 175, guard holds, pinned app/edge, internal readiness and Native/Primal signed fields and provenance checked. |
| 17 Dec 07:25 | P2/P5 | [#196](https://github.com/nostrmash/nostrmash/pull/196) includes separate implementation commits `606a871` and `1f17a43`. Paired hosted evidence in progress, no savings credited. |
| 17 Dec 07:25 | P3 | [#192](https://github.com/nostrmash/nostrmash/pull/192) `b130912` corrected direct selection and first-page budget. Unit and targeted route checks passed after preserving ancestor-error behavior. Hosted rehearsals pending. Runtime remains profile persistence, read-only event fallback and local threads. |
| 17 Dec 07:25 | P4 fixtures | Draft [#197](https://github.com/nostrmash/nostrmash/pull/197) has the bounded probe, canonical profile-winner fixture and isolated loss-clock change. Hosted evidence pending. No new eligibility in production. |
| 17 Dec 07:31 | Concurrent main update | A separate test/docs-only commit `58517383c606fa6c99e207516c1d995661d85f5a` triggered Coolify. Repository comparison found no runtime or migration changes. Verified front doors after deployment. |
| 17 Dec 07:32 | P4 scheduled proof | SQL and worker telemetry samples are scheduled every five minutes from 08:55 UTC through the first routine sweeps. No purge command or changed deadline is involved. At 07:32, 62,851 queue inserts, 0 queue deletes. |
| 17 Dec 07:32 | P4 tests | #197 CI/build/performance passed on `c3cbf3b`. The two independent defects have executable regressions. The follower history correction remains draft because it changes eligibility for a repeated loss under the existing pruning rule. |
| 17 Dec 07:37 | P3 release | #192 exact CI, signed receipt, build and protected/API checks passed. Coolify deployed `cbb4e8ecf60c6c1b79a1d0deaa113f5743da28ed`, four roles healthy, both activation flags false. App and edge rollback pinned. Signed read-only Native resolved an absent fixture without PostgreSQL insertion. Primal WebSocket read-only fixture emitted EOSE. |
| 17 Dec 07:47 | P2/P5 acceptance | [Exact hosted run](https://github.com/nostrmash/nostrmash/actions/runs/50000518636) passed the scoped integration, full CI, build and protected/API performance checks. Five alternating pairs on isolated PG. Median targeted claim WAL 817,117→62,280 B, first-seen WAL 434,454→54,000 B, search buffer accesses 1,539→1,250 and time 3.830→2.129 ms. Discovery full aged refresh WAL 4,188,789→1,115,933 B, post-sweep refresh 1,310,398→729,420 B. This is measured work in fixtures with integration parity, not a physical savings claim. Accepted in #196 as `d393c1b38266558946cec88fea9f6d630944596f`. |
| 17 Dec 07:48 | P2/P5 live | Coolify rolled out `d393c1b38266558946cec88fea9f6d630944596f`. Healthy coherent release at schema 175. In a bounded production comparison of derived kind 0/3/10002 events with no enrichment input, 613/613 before had an enrichment claim and 0/201 after had one. Other daily claims existed on every selected row. No production WAL or reclaimed-byte estimate from this cohort. |
| 17 Dec 07:51 | C canary begins | Event enabled, thread disabled. Two previously absent signed notes reached canonical storage from separate Native and Primal requests. Each has one genuine first relay sighting, succeeded derivation and a Meilisearch document. Subsequent local reads 1–58 ms from the host. A separate WS batch event returned and emitted EOSE without producing a canonical row, sighting or job. Coolify repeats its global variable, while only API/ingestor have the private socket mount. The worker and trust worker have neither mount nor event admission server. |
| 17 Dec 08:06 | C accepted | Fifteen minutes from 07:51:12 UTC. Both previously absent signed notes still resolve locally and the read-only WS control is still absent. Shared five-minute profile/event hydration attempts were about 77 before and 76 during C. Temporary relay and admission refusals preserve compatible fallback. Left direct persistence enabled and pinned the running app and edge before the separate thread rollout. |
| 17 Dec 08:09 | D canary begins | Coolify rolled out the same commit at 08:09:51 UTC with event and thread enabled. The successful missing focus request took 1,307 ms. An existing focus with a missing ancestor completed in 1,519 ms. After admission, both IDs had one first relay sighting, successful derivation and delivered Meilisearch documents. Local thread repeats returned in 38–42 ms. A paginated WebSocket control reached EOSE and its missing ancestor stayed absent. An early request each to an alternate focus and ancestor returned the compatible miss or partial result. |
| 17 Dec 08:12 | P4 probe readback | [#197](https://github.com/nostrmash/nostrmash/pull/197) head `63cc27d50b1892d5cbf809df8970ba8bb0a5edba` adds a first-seen frontier and follows the deployed replaceable worker's predicate. Both modes ran under read-only bounds. At 08:12, 64,680 queue inserts and zero deletes. The sampled 2,000 queue members are still protected by residence. One successful empty worker pass took 176 ms. |
| 17 Dec 08:14 | P2 live continuation | A later 2,000-row rolling sample found 1,392 fully derived, eligible cases across kinds 0/3/10002, with zero enrichment claims. Applicable daily claims remained present. This overlaps the earlier sample and is counted once. |
| 17 Dec 08:21 | Concurrent main update | Coolify rolled out `76f95f04ffede7c63c3a52a2e2aa80399c0862b1`. Its diff from the preceding production SHA is three qualification benchmark/test files and performance documentation. Verified both hydration flags, the SGI holds and all four roles again. Restarted the thread observation window from 08:21:33 UTC and moved the expected hourly replaceable sweep to about 09:21 UTC. The ongoing retention timer watches the live worker. |
| 17 Dec 08:22 | P4 exact draft checks | A hosted protected benchmark on the earlier draft reported the thread WS dispatch at 22.16 µs vs an 11.89 µs historical median, above the 1.75× gate, alongside a suite shift of +32%. The diagnostics change is SQL-only, and the draft was behind the deployed runtime. Kept the gate and integrated deployed main into the draft as `cffddc3` for renewed exact CI. The candidate fixes remain isolated and undeployed. [Protected check](https://github.com/nostrmash/nostrmash/actions/runs/50007812485/job/154149557810) |
| 17 Dec 08:37 | D accepted | Full 15 minutes on the new containers ended at 08:36:33 UTC. All four D/C fixture rows and first-relay records survived. Repeat local reads took 32–52 ms. Both D search documents survived, search work drained and both batch/pagination controls stayed absent. Closing shared five-minute receipts were about 92 attempted, 58 handled and 34 refused, versus 76/58/18 during C. In the 15-minute API log there were 56 successful profile persistence calls and 149 refusals, predominantly existing busy/quota/deadline guards. Keep watching refusal rates. Unknown per-ID WAL is excluded. Four inspected rows had 889–1,233 canonical column bytes, 186 provenance bytes and six to eight claims each, excluding indexes and other projections. |
| 17 Dec 08:37 | P3 operating state | Accepted direct public kind-1 and first-page thread admission stay on. To isolate a regression, disable the thread flag and redeploy through Coolify, then verify direct persistence. Independently disable event admission for full read-only event fallback. Retain the verified profile socket and flags. C and current D app/edge images are pinned. The rollback states were exercised during staged release; no rollback after acceptance was required. |
| 17 Dec 08:41 | P4 draft verified | On `cffddc34d2d88f5bb7eaee49a46fec12f92ceb1c`, hosted CI, build, protected performance and the API/WS load gate passed. No change to release gates. The runtime fixes remain draft under the approved scope. [Exact CI](https://github.com/nostrmash/nostrmash/actions/runs/50009293671) · [Exact performance](https://github.com/nostrmash/nostrmash/actions/runs/50009294175) |
| 17 Dec 08:49 | Independent production release | Coolify rolled out `d174af0df0615a3c9b960f9cce8649ff950e172d`, which changes existing Open Ranking age enforcement and adds a separately gated search route. Verified the new ranking-search flag and versioned audience are both off. All roles healthy, C/D flags and fixture reads intact, Native search and Primal EOSE passed. The worker restart put the next routine retention sweep near 09:49 UTC. The bounded preflight found 279 projected eligible versions across 317 initial source events in the first 49 minutes. |
| 17 Dec 09:00 | P4 first eligibility | The observer saw eight source events cross 24-hour residence, seven queued and eligible. The oldest source arrived at 08:59:55.675 UTC the preceding day. The authored-order page included seven eligible and 1,993 residence-protected rows. There were 66,835 cumulative queue inserts, zero deletes and no failed worker batches before its next scheduled pass. |
| 17 Dec 09:19 | P1 interim runway | The 09:17 snapshot had 0.873 GB of expanded-tag headroom including its commitment. The higher of the matched 30- and 123-minute rates was .0791 GB/day, pricing 11.04 days at that rate or 5.52 at twice the rate. Advance the advisory review to **20 Dec 09:00 UTC**, with the 48-hour notice from **18 Dec 09:00 UTC**. The alert service check passed and the active budget file hash stayed identical. At review, use matched kind/age costs to decide whether to retain or propose replacement limits. If no approved replacement is ready, keep the current fail-closed caps. |
| 17 Dec 09:49 | P4 first routine purge accepted | At the cutoff, three bounded, disjoint first-seen windows contained 317 source events, of which 280 were queued and eligible. The authored-order page also showed 1,720 residence protections. The scheduled worker reported 280 removals at 09:49:16.721 UTC. Its database operation took 414.84 ms, about 675 rows/s for this batch, with zero errors and a normal below-limit stop. Oldest eligible wait was 49m21s before the pass. The same cutoff had zero queued/eligible rows on readback and all 37 other source events survived. The next 2,000 inspected queue entries were residence-protected. Startup-era eligibility was light. Meanwhile 2,432 new queue entries arrived from 08:55 to 09:48, about 2,720/hour. Keep measuring full mature cohorts before concluding that cleanup keeps pace. |
| 17 Dec 09:50 | P4 resource readback | Window counters added 280 event deletes, 280 queue deletes, 280 relay sighting deletes and seven tag deletes. No applied-claim or SQL-search deletes appeared in this window. Their independent scheduled orphan/retention work remains in scope for later observations. PostgreSQL allocation rose 5.34 MB during concurrent work, including about .41 MB in the canonical relation. Dead tuples rose and physical shrink was zero. Whole-cluster WAL turnover in the 51-second comparison was about 121 MB, with concurrent graph and ingest activity. The 414.84 ms operation measures the purge with its synchronous cascades. Per-purge WAL and later page reuse remain unisolated. |
| 17 Dec 09:52 | Handoff resources | 554.244 GB physically available, PG 1.793874 GB, Meilisearch 7.645827 GB, retained WAL .369099 GB and sampled scratch zero. Combined allocation with commitments 11.119701 GB, leaving 43.880299 GB in the transition. Meili consumed .166389 GB of its growth allowance including drain. Expanded tags remained shortest at 12.09 days or 6.04 days at twice the matched rate. Retain the earlier 20 Dec review. |
| 17 Dec 09:53 | Handoff release verification | `d174af0df0615a3c9b960f9cce8649ff950e172d`, schema 175, four healthy roles, edge healthy, Coolify tracking main HEAD and `/docker-compose.epoch.yml`, auto-deploy on. Hosted CI, build and performance passed on this independent main update. Nine current healthy relay checkpoints and seven recent EOSE. Compact PageRank run 25 succeeded at 09:31 UTC with 244,728 input edges and 39,825 scores. Both hydration flags and post-purge fixture/search/WS checks passed. The current images and prior C-only images are pinned. The initial both-off staging release remains a verified rollback state. Coolify removed the later same-source both-off image before pinning. Disabling the opt-ins and redeploying a retained compatible release restores that behavior. |
| 17 Dec 09:55 | P4 post-pass monitor | Four new versions crossed residence after the completed cutoff, with the oldest eligible for 3m53s. The worker's count remained 280 and the error count zero. The observer remains active for the next routine passes. The first cycle verified removal, protection and the cascade boundary. Several later mature cohorts are needed to price cleanup throughput and reuse. |

**Active fixed ceilings in GB.** Canonical 6.50, claims 2.50, provenance 2.75, edges 5.25, graph history 1.75, profiles 1.50, feed/discovery 1.25, lists/tags/hashtags/URLs/references/queues/historical projections/SQL search 1.00 each. Original Meili baseline 7.509438464 GB plus 3.00 increment including .030 drain. Combined 55.00 GB including 1.680 GB commitments. Shortest priced family runway at activation was 14.06 days or about seven at twice the measured rate. The interim advisory review is 20 Dec 09:00 UTC. Keep the 100 GB physical reserve, 330 GB normal durable ceiling, WAL/temp, lease, queue, freshness and concurrency protections. Recheck at 24h (18 Dec), 24 and 31 Dec matched weeks, and 16 Jan / 17 Mar retention and capacity reviews.

### Correctness and continuity tranche, 17 Dec

| UTC | Work | Evidence and state |
|---|---|---|
| 10:37 | Release authority | Owner approved the two independently reversible schema-175 fixes in #197, including refreshing the server retention clock only for a strictly newer accepted loss. Direct SSH key signing was refused by the existing agent. Used the authenticated Coolify server console for scoped host work. |
| 10:44 | P2/P5 focused live verification | The newest 2,000 derived events had 1,743 empty enrichment inputs with zero claims and 257 candidate inputs with 257 claims. Among 2,000 projected recent events with an author-first-seen row, 1,556 kept an earlier observation and zero observations were later than the sampled event. The 2,000-candidate discovery page had zero orphans and zero newly materialized sources older than 31 days at projection. Both discovery writers still call the same bounded function. Ranking, pagination, stale-state behavior and incremental search retry remain covered by the accepted integration fixtures. These counts establish omitted production work. Physical savings and production-wide WAL attribution remain open. |
| 10:45 | P1 runway and recovery | The 10:43 observer measured 554.158 GB available, PG 1.853724 GB, Meili 7.650472 GB, retained WAL .352322 GB and zero scratch. Combined cost with commitments was 11.184196 GB, leaving 43.815804 GB. Meili headroom including drain was 2.828967 GB. Edges had 4.5272 GB of headroom and 8.99 days at the higher matched slope, or 4.50 days at twice that slope. Expanded tags had .8697 GB, 11.02 days at the matched slope or 5.51 days at twice it. The enabled alert timer retains its 18 Dec 09:00 notice and 20 Dec 09:00 advisory review. The admission budget identity remains fixed. |
| 10:46 | P3 verification and P4 follow-up | All four canonical kind-1 fixtures recomputed to their signed IDs, had live relay provenance and resolved locally. The first-page thread returned its persisted ancestor. Recent API logs showed 44 successful profile persistence calls and 149 refusals in 15 minutes. Public readiness, Native search and signed-event parity through Primal WS passed. Scheduled the existing read-only retention probe for 18 Dec 07:55–09:55 UTC, using 24 bounded samples. It runs in a transient systemd unit and can be rescheduled if the host reboots. |
| 10:49 | P4 full hourly cycle | At the cutoff, 519 source events crossed residence and 356 queued versions were eligible. The routine worker removed 356 in one 538.61 ms call, about 661 rows/s, with zero failed batches. The oldest eligible wait was 57m50s. At the same cutoff, 163 other source events survived and eligible debt was zero. In the first authored-order page the remaining 2,000 rows were still residence-protected. Admissions added 2,758 new queue records over the preceding 59m44s, about 2,770/hour. The smaller mature cohort reflects the initial collection period. |
| 10:49 | P4 cost readback | Window counters added 356 canonical and queue deletes, 856 relay sighting deletes and two tag deletes. Applied-claim and search-document delete counters were unchanged. The two samples bracketed 99.0 MB of cluster WAL turnover over about 87 seconds and 3.78 MB additional PostgreSQL allocation during concurrent work. The canonical relation added .205 MB despite the deletions. The worker measurement includes synchronous cascades. Page reuse and isolated cascade WAL need later observations. No page-inspection extension is installed. |
| 10:50 | #197 expiry fixture | The first expanded replay test reused yesterday's successful analytics marker. The second call correctly skipped work. The fixture now clears its own marker before exercising the next daily prune, and tests row absence separately before and after stale replay. Production keeps the daily marker and 35-day window. Exact head `26f344dabe918ffcb0f65c6f8d30bc7d102ff3ac` is in hosted CI. |
| 10:54 | Orphans and contention | The oldest 2,000-claim sample had 1,682 absent-source claims older than the one-hour grace. An indexed sample of 2,000 note search documents had zero orphans and two search sync entries were pending. The persisted schedules put search orphan maintenance at 14:58:08 and claim orphan maintenance at 14:58:38 UTC. The existing read-only probe is scheduled for four samples from 14:55 UTC to capture these passes. Across two five-minute windows before and around the hourly replaceable sweep, canonical insert p95 was 8.9 and 9.1 ms, shared hydration handled about 56 and 32 requests, and the guard-held sample fraction was .30 and .50. Journal holds were for existing profile and author queue depth or drain rules. The sweep itself succeeded. The window comparison leaves causality and sustained contention open. |

The latest owner-confirmed provider evidence is seven backups through 15 Dec
14:12:10 UTC. The Hetzner Console session entered an access hold during this
tranche. The live data root is on the primary server filesystem. Confirm the
newest completed backup through the provider when authenticated access is
available. Provider snapshots of a running server do not establish coordinated
database, search and Redis consistency. Full-server restore remains untested.
[Hetzner backup scope](https://docs.hetzner.com/cloud/servers/backups-snapshots/overview/)

At the 18 Dec verification, compare mature supersession arrivals and cutoff
debt with batch timing, orphan maintenance, retained WAL, relation allocation
and downstream queue health. Use existing worker counters and Prometheus
retention freshness alerts alongside the 2,000-row indexed probe. The alerts
detect overdue or failed sweeps. The probe tests the eligible backlog directly.
Extend the comparison across resumed hourly windows before attributing
physical reuse or sustained throughput to the two early cohorts.

### Release acceptance and handoff, 17 Dec

[#197](https://github.com/nostrmash/nostrmash/pull/197) merged at 11:06:55 UTC
as `cc49e068c3a8975ba3af04537bd52cd37a5f2c21` and Coolify finished at
11:08:03 UTC. All four roles and edge were healthy on that revision at schema
175. Coolify still tracks `main` HEAD through `/docker-compose.epoch.yml`,
with automatic deployment on. The merge tree is identical to PR head
`26f344dabe918ffcb0f65c6f8d30bc7d102ff3ac`. That head passed functional and
coverage checks, the full race suite, build, protected performance and the
API/WS load gate. Main build and performance passed on the merge commit, and
the duplicate main CI run was in progress at handoff.
[Exact PR checks](https://github.com/nostrmash/nostrmash/actions/runs/50035584638) ·
[Main CI](https://github.com/nostrmash/nostrmash/actions/runs/50038516886)

The profile correction in `7c7bad8` holds the authoritative coordinate lock
across the projection and uses the same winning event for fields, identities
and NIP-05. Fixtures covered concurrent and delayed repair, tied timestamps,
missing canonical state and deleted candidates. The loss correction in
`c3cbf3b` advances the 35-day server retention clock only for a strictly newer
accepted loss. The authored loss time still drives 7/30-day analytics. A
regain preserves the separately recorded first gain and its source. Fixtures
covered duplicate, stale and tied observations, repeated losses, regain,
expiry and stale replay after expiry. Each code fix remains a separate commit.
Live readback matched all 31 sampled newly derived canonical profiles against
their fields and NIP-05 verification records.

The new worker's normal startup pass removed 257 more eligible versions in
525 ms, with zero failed batches. By 11:09:51 the indexed page had 27 newly
eligible versions first seen after that cutoff. All 1,973 other inspected
versions were protected by residence. The two routine passes and this
startup pass removed 893 canonical events altogether. Use the 14:55 orphan
probe and the 18 Dec 07:55–09:55 probe to check the scheduled orphan sweeps,
mature hourly cohorts, contention and physical reuse. These probes are
transient and the transition alert timer is persistent.

All four hydration fixtures still had their canonical rows, first relay
sightings, successful derivation and exact Meilisearch documents. Both
read-only controls were absent from canonical storage. Signed lookup,
first-page thread completion, Primal EOSE, Native search and live 30-day
ranking pagination passed. The first four-minute log window on the new
release showed 39 successful profile persistence calls and 61 refusals.
Admission reopened after its normal profile-depth and search-freshness
holds. API keeps its read-only profile mount and the ingestor keeps the
writer. The limits remain seven configured and two dynamic relays, ten
attempts per second, one write slot, and two ordinary workers. Compact
PageRank is enabled and all SGI activation holds remain in force.

The new app and edge image prefixes are `15b282931c8a` and
`27d66c600793`. Exact IDs are pinned and inventoried alongside the immediate
`d174af0` rollback and the prior direct-only pair. The source-based recovery
procedure deliberately uses the currently reviewed release and explicit
profile/direct/thread flags. It is independent of historical image cleanup.
[Operations runbook](https://github.com/nostrmash/nostrmash/blob/cc49e068c3a8975ba3af04537bd52cd37a5f2c21/docs/operations.md#recover-guarded-hydration-on-the-current-release)

At 11:08:15 UTC, available physical space was **551.449068 GB**. PG used
1.884952 GB, Meilisearch 7.653962 GB, retained WAL .369099 GB and sampled
scratch zero. Combined committed use was **11.218914 GB** with **43.781086 GB**
left. Meili growth including its commitment was .174523 GB. Matched PG+Meili
growth was 2.2136 GB/day over the short window and 1.8174 over the longer
window. These are transient allocation slopes. The live lease was open with
zero warnings and the version-1 budget checksum still began `d0cf391a6aca`.

| Family | Allocated GB | Headroom with commitments, GB | Days at higher matched slope |
|---|---:|---:|---:|
| Canonical | .405783 | 5.934217 | 14.71 |
| Claims | .156819 | 2.303181 | 16.36 |
| Relay provenance | .172696 | 2.522304 | 14.09 |
| Graph edges | .376644 | 4.523356 | 11.24 |
| Graph lists | .021578 | .933422 | 115.08 |
| Graph history | .085524 | 1.314476 | 12.32 |
| Expanded tags | .030843 | .869157 | 18.15 |
| Hashtags | .004948 | .965052 | 94.95 |
| URLs | .001892 | .968108 | 309.53 |
| References | .013672 | .921328 | 41.34 |
| Profiles | .069280 | 1.310720 | 13.10 |
| Feed and discovery | .092381 | 1.057619 | 12.08 |
| Queues | .046629 | .913371 | 6.73 |
| Historical projections | .007430 | .927570 | 18.88 |
| SQL search | .021496 | .878504 | 28.09 |

Queues priced at 3.37 days in the doubled short-window sensitivity. Their
observed allocation reflects transient work and the deployment interval.
The early 20 Dec 09:00 UTC advisory review remains appropriate. Verify the
18 Dec 09:00 UTC advance alert and check queue growth and age side by side
before any future budget decision. The approved ceiling and all other
guards stay in effect.

| Package | Engineering and deployment | Production verification | Elapsed-time checks |
|---|---|---|---|
| P1 | Complete and live | Budget v1, lease, hard limits, inventory and timer readback passed | 18 Dec continuity and alert delivery. 20 Dec advisory review with refreshed runway and provider access. |
| P2 | Complete and live | Empty and applicable claim parity, first-seen observations and incremental search passed | Compare matched production WAL and durable allocation at 24/31 Dec, then 30/90 days. |
| P3 | Complete and live | Four exact fixtures, both controls, profile persistence, local reads, search and recovery references passed | Check guard refusals and foreground work at 24 hours and the weekly comparisons. |
| P4 | Approved fixes complete and live | Exact hosted fixtures, live profile parity, two routine sweeps and startup sweep passed | Orphan cleanup today, mature cohort throughput and reuse from 18 Dec, then 24/31 Dec. |
| P5 | Complete and live | Both writers, live overlay sample and 30-day ranking pagination passed | Check steady overlay allocation and writer refresh costs at the weekly and 30/90-day checkpoints. |

The architectural reviewer should test whether mature per-kind survivor
curves and index reuse support the current-rate and content-heavy capacity
assumptions. Identify the lasting history and projection allocations that
drive the remaining 330 GB gap. Keep distinct the live operating limits,
short-lived queue growth, physical reclamation and steady-state durable
growth. Preserve the existing product boundaries and deferred experiments.

## Sustainability tranche execution record

See the [current worksheet](resource-efficiency-v2-evidence.md#17-december-continuation-tranche)
and [sustainability plan](resource-efficiency-v2-sustainability.md#current-tranche-execution-pointer).
Continue the same schema-175 epoch and production safeguards. The latest
approved scope covers the profile repair, a recovery-gated task-history
pilot, profile batching, historical correctness candidates and disposable
relay search work.

| Workstream | Release and verification boundary |
|---|---|
| Profile repair | [#201](https://github.com/nostrmash/nostrmash/pull/201). Full production-shaped rehearsal, exact checks, funding and then live cohort verification. |
| Search lifecycle and relay projection | [#204](https://github.com/nostrmash/nostrmash/pull/204). Disposable engine and SQL verification. The live pilot requires positive current recovery evidence. Recurring maintenance and trigger cutover require separate decisions. |
| Historical analytics | [#203](https://github.com/nostrmash/nostrmash/pull/203). Calendar output and receipt candidates isolated. Production continues the v1 response and current receipt schedule. |
| Retention and acquisition | Normal purge and orphan scans. Record matched debt and physical stock through the 18 Dec observation and 20 Dec advisory. |

The operating baseline verified on 17 Dec had all four roles and edge on
`6c1da523279e297e7e30eab6853f5884f94268b7`. Both app and edge had matching
local rollback tags. The first large regular replaceable pass removed
3,322 events in two batches. Funding, present cap identities, forecast
assumptions and outstanding recovery evidence are in the current worksheet.

### Release acceptance, 17 Dec

[#206](https://github.com/nostrmash/nostrmash/pull/206) integrated the
#201 groomer and coalescence changes with the validated 85 ms pacing
and corrected CI failure propagation. It merged at 16:51:07 UTC as
`9e14012356abed87c97d3b6b308353d8e08ca5f0`. Production started the new
roles at 16:52 UTC. Schema 175, four application roles, edge and Meili
readbacks and both app/edge rollback pairs passed. [Exact paced CI](https://github.com/nostrmash/nostrmash/actions/runs/50101118717)

The initial live wave cleared under the unchanged safeguards at 16:57:21.
All 512 sampled repaired profiles matched the graph. Production lineage,
live repair allocation, watcher throughput and remaining steady-cycle
comparison are in the [tranche worksheet](resource-efficiency-v2-evidence.md#17-december-continuation-tranche).
The #205 fallback passed hosted checks and was superseded by the combined
release. GitHub recorded #201 as merged by ancestry at the same commit
through #206. The failed unpaced gate remains in its run history.

The two draft workstreams passed hosted correctness tests. The 20-second
Meilisearch cadence and the checkpoint-backed search fallback each missed
their decision criteria. The live task-history pilot remains recovery-gated.
The Native v2 and receipt candidates await evidence and product approval.
Recurring retention and budget reviews remain on the existing calendar.

At 17:27 UTC the second consecutive trust refresh was verified in
production. The prior 23,448-recount-mark burst did not recur. Observed
queue writes were about 90% lower across matched 29-minute windows.
The sample graph parity passed again. Main CI, performance and build
passed on the deployed SHA. All evidence, longer-term measurement
limits and the conditional feed-only funding proposal are in the
[worksheet](resource-efficiency-v2-evidence.md#17-december-continuation-tranche).

### Operational checkpoint, 17 Dec

The production revision remains
`9e14012356abed87c97d3b6b308353d8e08ca5f0` on schema 175. The latest
scheduled refresh verified 512/512 authoritative profile results,
ordinary repair freshness within the 240-second guard and 13 new
recount marks versus the pre-fix comparison of 23,448. The latest
normal replaceable pass removed 3,338 records. Exact production
measurements, active ceilings and search recovery evidence are in
the [operational worksheet](resource-efficiency-v2-evidence.md#17-december-operational-checkpoint).

[#205](https://github.com/nostrmash/nostrmash/pull/205) closed as
superseded by [#206](https://github.com/nostrmash/nostrmash/pull/206).
The architectural evidence remains available in
[#203](https://github.com/nostrmash/nostrmash/pull/203) and
[#204](https://github.com/nostrmash/nostrmash/pull/204).

The profile rehearsal uses Bash pipe failure handling and returns
the captured benchmark status after printing diagnostics.
A known failed hosted run is red and the exact paced and merged main
runs passed. The narrow adjacent audit found no equivalent masked
benchmark exits in the trust lifecycle, retention/restore, projection
or structural benchmark paths reviewed. The remaining default-shell
coverage summary is diagnostic. The coverage test and policy checks
retain their own exit status. [Failed unpaced run](https://github.com/nostrmash/nostrmash/actions/runs/50101051397),
[exact paced run](https://github.com/nostrmash/nostrmash/actions/runs/50101118717),
[merged main run](https://github.com/nostrmash/nostrmash/actions/runs/50106168727),
[workflow shell semantics](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#jobsjob_idstepsshell)

The 18 Dec observation and 09:00 UTC advance alert still await their
scheduled times at this checkpoint. The continuation is scheduled
for 18 Dec 10:05 UTC after the observation window. Read the existing
retention-followup and transition-alert journals, freshness, matched
family stock and observed lease transitions. Use normal scheduled
maintenance. If alert delivery fails, verify the existing route and
report the failure. Preserve the 20 Dec 09:00 UTC advisory.

The current feed/discovery limit is 1,250,000,000 bytes. It stays there
until the scheduled review establishes both necessity and affordability.
The only conditionally approved adjustment is 1,750,000,000 bytes
for seven days. Price the whole operating interval with unchanged
commitments and independently funded recovery. Compare the live and
proposed overrides in shadow, each against the original bound baseline.
Verify that only the feed cap, seven-day review timestamp and decision
metadata differ. Keep a durable prior-policy rollback reference.
If the checks pass, use the [existing single-publisher runbook](../operations.md#fresh-database-bootstrap).
Verify lease denial and recovery, normal writer consumption, the alert
route and the review before expiry. On failure restore the exact prior
override under a hold and keep intake held if the old ceiling is crossed.
If the specific cap is insufficient or another family is unfunded,
leave v1 active and publish the exact required funding.

The November search snapshot restored successfully in isolation, with
the full bounded candidate UID set recovered. The live task pilot
remains held for current-generation capture and scope-specific restore
proof, plus positive evidence on external or operator task-ID retry.
There was no production search deletion, snapshot change, rebuild
or budget activation during this checkpoint.
