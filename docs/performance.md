# Performance Hot Paths

Use this page to decide where performance work belongs and what evidence should accompany it. The goal is not generic tuning; it is repeatable measurement on the paths that actually matter.

No hard numeric latency or throughput budgets are set here yet. Where baselines are missing, the immediate target is repeatable evidence first, then tighter budgets later.

Contributor flow:

1. Map your change to a hot path below.
2. Run targeted benchmark/load scenarios before and after.
3. Include evidence summary in PR/release notes for perf-sensitive changes.

For command details, see [testing.md](testing.md). For rollout expectations when regressions are found, see [../RELEASE.md](../RELEASE.md).

## Hot-path map

| Hot path | Why it matters most | First evidence to reach for |
| --- | --- | --- |
| Thread views | core interactive read path across native HTTP, Primal HTTP, and WS | route latency, thread benchmarks, query/store traces |
| Batch reads | bursty fan-in path that can dominate tail latency | batch benchmarks, API latency, DB pressure |
| User-info/profile aggregation | high-frequency fan-out path with shaping overhead | profile benchmarks, request latency, metadata-enrichment traces |
| Replay/rebuild execution | recovery speed and rollout safety | worker queue metrics, rebuild timings, replay benchmarks |
| Derivation fan-out | sustained background throughput and staleness control | worker execution metrics, queue pressure, derivation benchmarks |

## Performance principles

- Benchmark before tuning.
- Profile before changing query or index shape.
- Keep perf telemetry low-cardinality and deployment-stable.
- Prefer representative scenarios (realistic thread depth, batch sizes, replay volume) over synthetic trivia.

## Top hot paths

### 1) Thread views (native + Primal HTTP + Primal WS)

Why it matters:
- Thread reads are a user-facing critical path and combine multiple dependent reads (focal event, ancestors, replies, pagination).
- This path is exercised across three surfaces and regressions are visible quickly in product UX.

Entrypoints and responsible packages:
- Routes: `GET /api/v1/threads/{eventId}`, `GET /primal/v1/threads/{eventId}`, Primal WS `thread_view`.
- Transport handlers/gateway: `internal/api/handlers.go`, `internal/api_primal/handlers.go`, `internal/api_primal/ws_gateway.go`.
- Shared orchestration: `internal/query/service.go` (`GetThread`, `GetThreadWindow`).
- Store reads: `internal/store` thread/event fetch paths.

Primary resource sensitivities:
- DB query latency and index shape for ancestor/reply lookups.
- DB pool pressure under concurrent thread windows.
- CPU and allocations from thread assembly, ordering, and transport-specific shaping.
- Network payload size for deep threads, especially WS stream variants.

Current observability/benchmark coverage:
- Metrics: API request duration by route template; Primal WS request duration by `request_kind`; DB op latency/error signals for thread primitives (`get_event_replies`, `get_event_ancestors`, `get_event_raw_by_id`).
- Tracing: `http.request -> query.* -> store.*` and WS request spans.
- Benchmarks: `internal/query/service_benchmark_test.go` (`GetThreadWindow`) and `internal/api_primal/ws_gateway_test.go` (`thread_view` benchmark coverage).

Desired future benchmark/load-test coverage:
- End-to-end thread-view load tests across shallow/medium/deep threads.
- Mixed-surface concurrency tests (native HTTP + Primal HTTP + WS together).
- Memory-allocation tracking for large descendant windows and metadata enrichment.

### 2) Batch reads (event + profile batch endpoints)

Why it matters:
- Batch reads amortize client round trips but can create large bursty DB and allocation pressure.
- They are common API fan-in points and can dominate tail latency under heavy clients.

Entrypoints and responsible packages:
- Routes: `POST /api/v1/events/batch`, `POST /primal/v1/events/batch`, `POST /api/v1/profiles/batch`, `POST /primal/v1/user_infos`.
- Transport handlers: `internal/api/handlers.go`, `internal/api_primal/handlers.go`.
- Shared read orchestration (partial): `internal/query/service.go` (`GetEventBatch`, `GetUserInfos`).
- Store batch reads: `internal/store` event/profile batch query paths.

Primary resource sensitivities:
- DB read amplification from large `IN` sets and ordering requirements.
- CPU/allocations for input normalization, deduplication, stable-order rebuild, and missing-id/missing-pubkey computation.
- Network and request-body pressure for large batched payloads.
- Queue-free but DB-heavy contention with other API/worker workloads.

Current observability/benchmark coverage:
- Metrics: API request duration and rate-limit controls for batch routes; Primal WS request metrics for compatibility batch-like calls.
- Tracing: `query.*` and `store.*` spans where routed through shared query service.
- Benchmarks: `internal/query/service_benchmark_test.go` (`GetUserInfos`) and WS `user_infos` benchmark coverage in `internal/api_primal/ws_gateway_test.go`.
- Gap: explicit benchmark coverage for large event-batch ordering/missing behavior is still limited.

Desired future benchmark/load-test coverage:
- Batch-size scaling tests (small/medium/large) for both event and profile/user-info paths.
- Mixed hit/miss ratio scenarios to capture missing-id handling costs.
- Sustained load tests with realistic client burst patterns and body-size ceilings.

### 3) User-info/profile aggregation (including metadata enrichment)

Why it matters:
- Profile and user-info reads are high-frequency and frequently chained into other responses (threads, feeds, compatibility payloads).
- Aggregation quality directly affects perceived product responsiveness and fan-out behavior.

Entrypoints and responsible packages:
- Routes: `GET /api/v1/profiles/{pubkey}`, `GET /primal/v1/profiles/{pubkey}`, `POST /primal/v1/user_infos`.
- WS compatibility paths: `user_profile`, `user_infos`, and metadata enrichment helpers in `internal/api_primal/ws_gateway.go`.
- Query layer: `internal/query/service.go` user/profile assembly methods.
- Store layer: profile projection reads in `internal/store`.

Primary resource sensitivities:
- DB latency for profile projection lookups and metadata-event fetch follow-ups.
- CPU/allocations for pubkey normalization, ordered joins, and compatibility response shaping.
- Network expansion when profile metadata is attached to larger result sets.

Current observability/benchmark coverage:
- Metrics: DB operation telemetry for `get_profile_by_pubkey`; API and WS request duration metrics on profile-related routes/request kinds.
- Tracing: profile-related `query.*`/`store.*` spans.
- Benchmarks: `GetUserInfos` in `internal/query/service_benchmark_test.go` and WS `user_infos` handling benchmarks.
- Gap: limited direct benchmark coverage of metadata-enrichment fan-out attached to non-profile requests (for example thread and feed shaping).

Desired future benchmark/load-test coverage:
- Fan-out tests where one response requires metadata for many distinct pubkeys.
- Cache-hit vs cache-miss style scenarios (when projection rows are present vs sparse).
- Transport-specific profile shaping cost comparison (native vs Primal HTTP vs WS).

### 4) Replay/rebuild execution

Why it matters:
- Rebuildability is a core system contract; replay/rebuild speed determines recovery time and rollout safety for projection changes.
- This path can contend with live ingest/API traffic and stress DB + worker coordination.

Entrypoints and responsible packages:
- Admin rebuild control: `GET/POST /admin/v1/rebuilds`, `GET /admin/v1/derivation-versions`.
- Replay tooling: `internal/replay` execution path.
- Rebuild orchestration: `internal/derivation/rebuilds.go` and related worker execution flow.
- Queue/storage interaction: `internal/jobs`, `internal/store`.

Primary resource sensitivities:
- DB read/write throughput and transaction contention during large rebuild waves.
- Worker queue claim/complete/fail throughput and retry/dead-letter behavior.
- CPU for projection recomputation and JSON/event transformation steps.
- Potential I/O and memory pressure when replay fixtures or large datasets are loaded.

Current observability/benchmark coverage:
- Metrics: queue operation metrics, worker execution latency by `job_type`/`outcome`, rebuild-oriented alerts and recording rules.
- Tracing: `worker.queue.claim_available`, `worker.job.execute`, and store spans.
- Benchmarks: targeted replay fixture benchmark coverage (`internal/replay/fixture_benchmark_test.go`).
- Gap: limited end-to-end replay/rebuild throughput benchmarks under concurrent load.

Desired future benchmark/load-test coverage:
- End-to-end rebuild load tests with representative dataset sizes and mixed job types.
- Replay+worker concurrency tests to expose contention between rebuild and normal processing.
- Repeatable timing baselines for rebuild phases (queueing, execution, completion).

### 5) Derivation fan-out (worker-heavy canonical-event path)

Why it matters:
- Canonical ingest can fan one event into multiple downstream derivation actions; this defines sustained background throughput.
- Regressions here increase queue lag, retry storms, and projection staleness.

Entrypoints and responsible packages:
- Ingest write/publish boundary: canonical event insert and enqueue in `internal/store/events.go`.
- Queue lifecycle: `internal/jobs/queue.go`.
- Worker execution: `cmd/worker/main.go`, derivation handlers in `internal/derivation/handlers.go`.
- Upstream event flow: `internal/ingestor/live/processor.go` and backfill runner paths.

Primary resource sensitivities:
- Queue and DB contention (`claim_available`, completion/failure transitions).
- Worker CPU and allocations for derivation/reference extraction and projection writes.
- Concurrency tuning (`WORKER_CONCURRENCY`) and backpressure behavior.

Current observability/benchmark coverage:
- Metrics: queue op duration/errors and worker execution duration by `job_type`/`outcome`.
- Tracing: worker queue claim and job execution spans.
- Benchmarks: derivation hot function benchmarks (`internal/derivation/handlers_benchmark_test.go`).
- Gap: limited integrated fan-out throughput benchmarking across queue + derivation + store writes.

Desired future benchmark/load-test coverage:
- Throughput and tail-latency testing across multiple `WORKER_CONCURRENCY` levels.
- Mixed job-type load with controlled failure/retry injections.
- Queue-depth growth/recovery characterization under sustained ingest pressure.

## Measurement ownership notes

- `internal/query` owns shared read-orchestration benchmark scenarios (thread window, batch profile assembly).
- `internal/api_primal` owns WS compatibility shaping benchmarks where transport-specific fan-out is significant.
- `internal/jobs` + `internal/derivation` own worker/queue throughput and retry/dead behavior characterization.
- `internal/replay` owns replay fixture and replay-runner performance baselines.

Future performance changes should cite which hot path is being optimized and include before/after evidence from the relevant benchmark or load-test scenario listed above.

### Example: choosing evidence for a thread-path change

If a change touches thread assembly or reply pagination:

1. Start with the thread hot path section on this page.
2. Run the relevant thread benchmark before and after.
3. Check API route latency or WS request timing if the change affects transport shaping.
4. Use traces to separate store time from query assembly time before concluding where the regression lives.

## Compact iterative trust ranking

The optional PostgreSQL follow-only worker path replaces string adjacency and its duplicate weighted map with run-local integer IDs and contiguous adjacency. Score staging and promotion are shared. Use the same input and host to compare the two paths.

```bash
NOSTRMASH_RANK_BENCH_FULL=1 go test ./internal/trust -run '^TestCompactRankingDegreeSkewedParity$' -v -count=1
NOSTRMASH_RANK_BENCH_FULL=1 go test ./internal/trust -run '^$' -bench '^BenchmarkTrustDegreeSkewedRanking$' -benchmem -benchtime=1x -count=3
NOSTRMASH_RANK_BENCH_POSTGRES=1 go test ./internal/trust -run '^TestRuntime_DegreeSkewedRankingPostgres$' -v -count=1
```

The PostgreSQL measurement requires a disposable `TEST_DATABASE_URL`. Values `1`, `2`, and `3` for `NOSTRMASH_RANK_BENCH_POSTGRES` load 425,600, 851,200, or 1,276,800 degree-skewed edges. Each mode gets an identical fixture in a separate schema and completes cleanup before the next fixture. Choose a scale after allowing for the indexed graph, WAL growth, database scratch space, and the host's operating reserve. The smaller fixture measured about 465 MB for the edge table and indexes. At that density the largest fixture would use about 1.4 GB before scratch and WAL.

The harness triggers the real worker run and claims the PostgreSQL-only sync, compute, and promote jobs. It records the initial input-edge count, then reads the existing stage histograms for graph loading, adjacency and weights, rank iteration, score staging, publication, and recount. It verifies exact score bits and order, the current publication generation, stage cleanup, and the observed and qualified counts against independently seeded input. Cycle one uses a freshly loaded fixture. Cycles two and three repeat on the same worker and graph. The database and OS caches retain activity from fixture creation. Stage heap gauges are boundary samples. Measure worker peak RSS, GC, cgroup pressure, and database effects separately.

The full in-memory fixture generates 667,840 nodes and 34,730,656 follow edges, with ten communities, cross-community hubs, dangling nodes and twenty seeds. It times adjacency construction and iteration. The reference models text decoding by allocating the follower and followed strings per row. The compact path copies a pubkey at its first occurrence. Use the PostgreSQL lifecycle harness to measure database transport, staging and publication.

| Apple M4 Pro, Go 1.26.12 | Reference | Compact |
| --- | ---: | ---: |
| Median of three full-size iterations with graph construction | 79.50 s | 2.15 s |
| Allocated bytes per operation | 8.90 GB | 0.622 GB |
| Allocation count per operation | 72.5 million | 0.673 million |
| Maximum process RSS in separate single-mode runs | 5.03 GB | 0.619 GB |
| Compute and stage on local PostgreSQL 18, one warmed pair | 1.017 s | 0.376 s |
| Compute through publication and recount, same PostgreSQL pair | 1.220 s | 0.568 s |

All full-size ranks and scores matched exactly, with zero measured L1 and maximum score delta and total mass 1.000000000000068. The earlier PostgreSQL pair published 10,000 identical ordered scores from 425,600 edges. The isolated lifecycle tests also verify that a failed compact publish leaves the last complete generation readable.

Before considering a worker canary, compare complete graph scan, stage, publish and recount under representative concurrent load and collect actual worker RSS, heap, GC, cgroup memory pressure, and DB resource use (see [Trust runs](operations.md#trust-runs)). The synthetic CPU and memory figures do not price database traffic or establish a production-safe expansion budget.

## Repeatable load-test suite

The repo now includes a small repeatable load-test suite in [`../loadtest`](../loadtest) with scenario wrappers in `make`:

- `make loadtest-api`
- `make loadtest-worker`
- `make loadtest-ingest`
- `make loadtest-replay-rebuild`

Use [`../loadtest/README.md`](../loadtest/README.md) for prerequisites, environment knobs, captured outputs, and high-level interpretation guidance.

## Baseline storage over time

Performance outputs are now preservable as lightweight snapshots under `benchmarks/history/<run-id>/`.

Collection path:

- Local/manual: `make perf-collect`
- Local/manual protected-only: `make perf-protect-collect`
- Optional with load-test outputs: `PERF_COLLECT_INCLUDE_LOADTEST=1 make perf-collect`
- GitHub Actions manual workflow: `Performance Snapshot` (`.github/workflows/perf.yml`)

What is collected:

- Raw benchmark outputs (`benchmarks/*.txt`) from the hot benchmark suites.
- Snapshot `collect_scope` metadata (`full` vs `protected`).
- Snapshot metadata (`metadata.json`) with timestamp/ref/SHA and run knobs.
- Optional copied load-test outputs (`loadtest/results`) when explicitly requested.

How comparisons are intended to work:

- Compare equivalent benchmark files across two snapshots with `benchstat`.
- Compare protected snapshots with `make perf-protect-compare BASELINE_DIR=... CURRENT_DIR=...` (median `ns/op` report for protected benchmarks).
- Compare load-test scenario `summary.txt` files between snapshots for throughput/latency/retry trends.
- Use the same bench count and similar environment settings to reduce noise before concluding regressions.

### Baseline artifacts, gating, and recalibration

Pushes to `main` publish two baselines as Actions artifacts. Pull requests
download the latest successful artifact, captured on the same runner class.
The workflow does not push to `main`. The committed copies are the seed used
when no artifact exists yet (the first run after this lands, or a fork pull
request that cannot read Actions artifacts):

- **Protected benchmarks** → artifact `protected-baseline` (`main-latest/` plus
  `history.ndjson`), seeded from `benchmarks/history/protection/main-latest/`.
- **WS + API load harness** → artifact `loadtest-baseline`
  (`main-latest/summary.json` plus `history.ndjson`). The harness runs against
  a replay-seeded Postgres so the numbers reflect a populated schema. Seeded
  from `loadtest/baseline/main-latest/summary.json`.

What is gated on pull requests:

- **Load harness — error rate only.** The `loadtest-compare` job seeds an
  identical backend, replays the harness, and runs
  [`scripts/loadtest_compare.sh`](../scripts/loadtest_compare.sh). A channel
  fails the gate only when its error rate is both above the absolute floor
  (default 1%) **and** more than doubles versus the baseline channel. Latency
  (p95/p99) is reported but **advisory** — runner variance makes it too noisy
  to gate on today.
- **Protected benchmarks.** The `compare` job fails when a benchmark's median
  ns/op is slower than `PROTECTED_HISTORY_FACTOR` (default 1.75×) the median
  of the last `PROTECTED_HISTORY_WINDOW` (default 40) main snapshots. The
  suite-shift table is still written. A row that lags the suite by
  `PROTECTED_THRESHOLD_PCT` (default 15%) is listed as informational and does
  not fail the job. A benchmark that got faster does not fail it either.
  These microbenchmarks move by about 1.5× between GitHub-hosted runners, so
  the gate is there to catch a real doubling of one benchmark.

Append-only history and recalibration:

- Each main run downloads the previous baseline artifact, appends one compact
  NDJSON line (via
  [`scripts/perf_history_append.sh`](../scripts/perf_history_append.sh)), keeps
  the last 90 entries, and uploads the artifact again. A rerun of the same
  commit replaces that commit's line. The committed
  `loadtest/baseline/history.ndjson` and
  `benchmarks/history/protection/history.ndjson` files seed the first artifact.
- The manual `recalibrate` job (`workflow_dispatch` with
  `recalibrate_gates=true`) reads those artifact histories when they exist and
  runs [`scripts/gate_recalibrate.sh`](../scripts/gate_recalibrate.sh). It
  prints how often the configured history-band factor would have failed a
  later run, plus the load-harness error-rate suggestion. It is advisory: a
  human changes the factor if they agree.

Why latency and load are still not hard-gated on absolute values:

- Signal quality is environment-sensitive (host contention, DB state, fixture
  shape); the error-rate gate is chosen because it is the most variance-robust
  signal.
- The recalibration workflow exists precisely to decide, from real accumulated
  variance, when latency is stable enough to gate.

### Nightly fuzz budget

The WS/API fuzz targets' seed corpora run on every PR through the normal test
suite, but a real `-fuzz` execution budget runs nightly via
[`.github/workflows/fuzz.yml`](../.github/workflows/fuzz.yml) (and on demand
through `workflow_dispatch`). It calls `make fuzz`
([`scripts/fuzz_all.sh`](../scripts/fuzz_all.sh)) to give each target a bounded
budget off the PR critical path. A crash is a real bug, so the job is gating and
uploads the crasher input as an artifact for replay. Fuzz is deliberately out of
recalibration scope: its gate is binary (crash = bug), so there is no threshold
to tune.

## Regression protection

Protected surfaces:

- thread assembly (`BenchmarkServiceGetThreadWindow`)
- batch/profile read assembly (`BenchmarkServiceGetUserInfos`, `BenchmarkServiceGetEventBatch`)
- compatibility-heavy WS dispatch (`BenchmarkWSGatewayDispatchCacheCallThreadView`, `BenchmarkWSGatewayDispatchCacheCallUserInfos`)
- replay/rebuild hot paths (`BenchmarkLoadFixtureFile`, `BenchmarkDeriveEventReferences`)

Mechanism:

- Local:
  - `make benchmark-protected` for focused repeatable signal (`-count=5`).
  - `make perf-protect-collect` to snapshot protected benchmark outputs.
  - `make perf-protect-compare BASELINE_DIR=... CURRENT_DIR=...` for median `ns/op` comparison on protected benchmarks.
- CI (`.github/workflows/perf.yml`):
  - **Automatic on every PR** (`compare` job): compares the current protected
    snapshot with the latest `protected-baseline` artifact (or the committed
    seed when that artifact is not there yet) and fails when a benchmark is
    slower than 1.75× the recent main-history median.
  - **Automatic on push to `main`** (`baseline` job): refreshes the protected
    snapshot, appends a pruned history line, and uploads the `protected-baseline`
    artifact. It does not push to `main`.
  - Manual `workflow_dispatch` run still supports ad-hoc baseline-artifact
    comparison (`baseline_run_id` + `baseline_artifact_name`) and the
    `recalibrate_gates` recommendation job. Ad-hoc enforcement uses 1.75× the
    chosen baseline snapshot.

Release vs investigation policy:

- **Default/advisory**: regressions trigger investigation and owner sign-off; run does not fail automatically.
- **Release candidate**: run with `enforcement_mode=release_candidate`; use `fail_on_regression=true` when signal quality/environment are controlled enough for stricter enforcement.
- Missing baseline artifacts are treated as non-blocking evidence gaps, not silent success.

Why this level of strictness now:

- Benchmark noise still exists across machines/DB state.
- Compatibility/load surfaces are valuable as directional signals but not universally deterministic gates yet.
- This mechanism preserves evidence and introduces optional strictness only when a release manager explicitly opts in.

## Qualification recount comparison

Run the opt-in PostgreSQL experiments against a disposable database specified by `TEST_DATABASE_URL`. Each uses 425,600 follow edges with varying degrees and 120,000 stats rows. The static comparison tests four voter-change samples across a bounded fresh recount, an aggregate into rebuildable staging with bounded application, and differential invalidation and recomputation. The live replay uses the same 80-voter turnover as the static moderate sample and runs 256 follow and unfollow transactions while staged publication is in progress. It tests an uninterrupted pass and a publisher session loss after ten application pages.

```bash
NOSTRMASH_QUALIFICATION_BENCH=1 go test ./internal/store/trust -run '^(TestQualificationRecountStrategies|TestStagedQualificationLiveReplay|TestStagedQualificationWithholdsAndRecovers)$' -v -count=1
```

All exercised strategies must match an absolute recount after completion. For the live replay, compare qualified withholding duration, dirty-drain time, graph-write latency, largest publisher statement, statement WAL, shared and temporary blocks, and auxiliary relation bytes. The publisher WAL sums instrumented staging, count, and dirty-delete statements. Live graph and dirty-mark writes, generation locks and commit records require separate measurement. The transient sample includes the dirty and aggregate relations immediately before drain.

The staged test model pins one electorate and serves a null qualified count throughout apply and drain. It leaves observed counts readable. A restarted publisher acquires the session fence and rebuilds the aggregate from scratch. Profile graph writers share the generation fence with one another and mark affected targets atomically with the mutation. The publisher rechecks each target under the existing profile statistics lock namespace and compare-and-deletes the claimed revision. Creating an observed baseline after the stage cursor also requires a dirty mark. Publication takes a short exclusive generation fence and checks for remaining marks after acquisition. A blocked or incomplete pass keeps the metric pending. A genuinely missing observed baseline remains unknown.

The replay uses one synthetic graph writer, a single pinned generation and a simulated publisher disconnect. It does not measure PostgreSQL crash recovery, concurrent repair and retention, sustained dirty growth, actual voter turnover, overlapping generations, process memory, or database-wide WAL. Verify that every live, repair, rebuild, and retention writer participates in the fence before relying on this model. Use measured production voter turnover and sustained mixed workloads to decide whether qualified withholding and drain costs fit the agreed budget.

Keep historical tuning narratives in PRs, perf artifacts, or issue threads rather than in this doc. This page is the standing reference for how to measure and evaluate performance work, not a changelog of past optimizations.

## Contact-list crawler pilot sizing

Keep the baseline and approvals in the [execution ledger](design/social-graph-integrity.md#execution-ledger-and-dependency-gates). Sample the existing monitoring panels plus `scripts/ops/crawl-pilot-pg-baseline.sql` at fixed times on the authorized database. Compute WAL, read, write, temporary-space and archive-failure deltas only within a matching reset epoch. Gather retained WAL bytes separately from the monitoring filesystem sampler. Times from `pg_stat_database` require I/O timing to be enabled. Use host-level metrics when it is off. Check CPU, I/O, lock, queue, API and trust publication behavior with normal maintenance running. The calculator does not grant a lease.

Use `python3 scripts/ops/crawl-pilot-budget.py INPUT.json` with integer measurements. Review the input and raw evidence alongside its output. Use decimal bytes. Supply recovery reserve, minimum runway days, available disk, other daily growth, additional retained WAL peak and in-flight drain under the names in `scripts/ops/test_crawl_pilot_budget.py`. The same fixture enumerates the independent hourly and daily WAL, relay and queue measurements and the incremental per-author resource bounds. Its values are for testing only. A nonpositive capacity estimate exits 1. Missing measurements are errors rather than inferred zeros. Maintain the existing 100 GB operating floor and seven-day runway as minimums. A positive estimate is a proposed ceiling subject to the remaining stop, traffic and SLO budgets in the plan.

The ingestor can reserve worst-case authors, requests, bytes and edges using a finite process-bound lease. A resource breach, stale heartbeat or expired lease arrests further dispatch. Reserve work before any writes or network sends and leave room for accepted events still awaiting projection. A worker restart requires a fresh process-bound grant. This package supplies the tested guard and sizing calculation. The crawler integration enforces the grant at the dispatch boundary. Use `scripts/ops/crawl-pilot-observer.py` from the existing authorized monitoring host to renew the lease's pressure heartbeat. Its input has `prometheus` (the approved base URL), the same `lease` and `max_requests_per_relay` used by the ingestor, and `checks`. Each check supplies a `name`, a PromQL instant-vector `query`, source-sample `age_query` in seconds, `max_age_seconds`, and an approved `min` or `max`. Combine related measurements as bounded aggregate controls. Set those controls using the capacity worksheet and existing SLOs. Missing, stale, non-finite, ambiguous, or excessive observations publish an unsafe result and stop renewal. A crashed or unreachable observer leaves only a brief expiring heartbeat. Exercise this with staging data before any production pilot. The observer never modifies the lease, the ingestor configuration, or production workload.
