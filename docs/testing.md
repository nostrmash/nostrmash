# Testing

Use this page when you need to decide what to run for a change. It is the execution guide for CI parity, race testing, coverage policy, fuzzing, benchmarks, load tests, and contract drift.

## Quick path for contributors

If you are unsure what to run:

Prerequisite toolchain: Go `1.26.12` (`go.mod` and CI pin `1.26.12`; local recommendation is `1.26.12`).

Why this is pinned: `go.mod` requires `1.26.12` and CI runs that version. Using `1.26.12` locally keeps formatter, analyzer, race, and coverage behavior aligned with merge gates. Docker builder images currently use `golang:1.27.5`.

1. Run `make verify-docker` for reproducible parity using the pinned verify container plus ephemeral Postgres.
2. Add targeted checks from this page based on your change type (race, fuzz, benchmark, contract drift).
3. For schema/compatibility/release-sensitive changes, pair this page with:
   - `migrations.md`
   - `compatibility.md`
   - `../RELEASE.md`

## Open Ranking client smoke test

Point `TEST_DATABASE_URL` to isolated PostgreSQL. To exercise the pinned npub.world client, install its pinned `open-ranking` and `lru-cache` dependencies in a temporary directory, copy its `src/lib/open-ranking.js` there as an ESM file, and set `NOSTRMASH_NPUB_WORLD_RANKER` to that file. Run `go test ./internal/app/api -run '^TestOpenRanking' -count=1`. The client uses a loopback server and the fixture database while the test checks advertised capabilities, request handling and response caching. Run the full npub.world application against staging before a production capability rollout.

## Decide what to run

| If your change touches... | Start with | Then add |
| --- | --- | --- |
| General product code | `make ci` | targeted package tests if you need faster iteration |
| Concurrency-sensitive paths | `make test-race-policy` | `make ci` before review |
| API or compatibility contracts | `make contract-drift` | relevant handler and compatibility tests |
| Performance-sensitive paths | relevant benchmark or load-test command | `make perf-collect` when you need evidence |
| Coverage-sensitive packages | `make cover` or package tests | `make coverage-policy` |

## Common validation recipes

| Scenario | Recommended path |
| --- | --- |
| Small handler or query change | run focused package tests first, then `make ci` |
| Route or contract change | update docs/contracts, run `make contract-drift`, then relevant tests and `make ci` |
| Concurrency-sensitive change | run `make test-race-policy`, then finish with `make ci` |
| Perf-sensitive change | run the relevant benchmark/load scenario before and after, then store evidence with `make perf-collect` if needed |
| Schema or rollout-sensitive change | pair this page with `migrations.md` and `RELEASE.md`, then run the highest-signal checks plus `make ci` |

## Contact-list frontier replay

Run the offline scheduling comparison with `go test ./internal/replay -run '^TestFrontierPolicy' -v -count=1`. The built-in fixture checks lane quotas, oldest-due exploration, single-bridge progress, hysteresis, incomplete trust runs, concentrated support and spam reclassification. It assigns hypothetical outcomes for deterministic regression coverage.

Record candidate data separately on an authorized isolated snapshot. Set `NOSTRMASH_FRONTIER_REPLAY_FILE` to an 8 MiB or smaller JSON fixture and run `TestFrontierPolicyReplayRecorded` to compare three schedules over the same candidates and per-cycle author budget. The test only reads the specified local file.

```json
{
  "author_budget": 6,
  "cycles": [
    {
      "sequence": 1,
      "complete": true,
      "candidates": [
        {
          "author": "sample-001",
          "cohort": "single-bridge",
          "lane": "discovery",
          "due": 1,
          "crawl_hop": 3,
          "genuine_hop": 2,
          "seed_rank_band": true,
          "global_rank_band": false,
          "support_groups": ["bridge-a"],
          "legacy_audience": 24,
          "synthetic_admission": false,
          "spam": false,
          "known_outcome": "new_valid_list"
        }
      ]
    }
  ]
}
```

Use stable opaque author labels if the experiment does not need public pubkeys. Supply the discovery, refresh and retry states from the same existing crawler candidate window for all variants. Record `due` and `sequence` on a common cycle clock and reuse the author, lane and due value for the same work across snapshots. Use `genuine_min_hops` once the reachability snapshot has been validated against active seeds. Keep synthetic admission separately. Build rank bands from the named, published algorithm and generation. An unavailable band supplies no positive evidence. Use `null` for unassessed genuine reachability. Build support groups from bounded incoming probes on a pinned voter set with genuine reachability and moderation. Map ungrouped supporters to one shared empty group and retain group definitions and the probe cap with the experiment. Shared groups are a concentration measure for scheduling.

Each scheduling cycle evaluates the latest available completed inputs. Use `complete: false` for a cycle without a fresh complete trust observation. Fresh moderation can still remove experimental priority. The replay compares the bounded age-based lane order with a legacy large-audience proxy and a candidate using genuine reachability, rank bands, capped supporting groups and a reserved discovery slot. The candidate's score bands and two-run entry and exit are experiment hypotheses. They affect neither the runtime crawler nor voting, ingest admission or retention.

Use `new_valid_list`, `complete_unchanged` or `failed` for outcomes from independent bounded observations. Leave `known_outcome` empty when unobserved. The aggregate output reports selected and observed outcomes, new lists, moderation and synthetic-admission exposure, and the longest observed unserved wait by lane and cohort. The same outcomes should be available for independently sampled candidates from all three orders before comparing yield. The fixture does not model relay traffic, queue admissions caused by newly fetched lists or publication cost. Staging must measure useful lists per request and byte, held-out community coverage and worst-lane wait at equal traffic before any production priority trial.

## Held-out profile search replay

Run `go test ./internal/query -run '^TestProfileQualityHeldoutPGAndMeili$' -v -count=1` with `TEST_DATABASE_URL` against a disposable PostgreSQL instance. Set `TEST_MEILI_URL` and, where required, `TEST_MEILI_MASTER_KEY` to include actual Meilisearch retrieval and the PostgreSQL fallback after a search-index miss. The test removes its own indexed profiles.

The 22 constructed queries are held out from the original profile quality fixture. They cover multilingual exact and ambiguous names, small communities, missing reputation, inflated audience, newly indexed profiles and exact pubkey, npub and NIP-05 identities. Equally relevant homonyms receive equal relevance grades. The replay holds each engine's candidate pool fixed and compares deployed ordering, replayed raw scoring with and without a published-rank tiebreak, qualified scoring, and exact verified NIP-05 matching. It reports recall@20, NDCG@3, median retrieval time, the cost of a joined feature lookup and the number of cases where the raw-score tiebreak changes the candidate order. The legacy trusted counter supplies the cost proxy. A ready qualified audience count remains an independent contract.

The duplicate NIP-05 case isolates verification from the lexical matches and audience features. An exact identity requires proof tied to the current claim. These synthetic judgments support regression checks and comparisons of ranking strategies within captured candidates. They do not measure production recall, the rate of relevance ties or the experience of unranked communities.

A production tiebreak would need a bounded batch of candidate keys and exact rank from one published graph generation. The existing provider lookup returns scores and the publication time. It does not expose a generation-pinned rank map, and its combined latest projection can also contain graph-only membership. Specifically test ranked versus unranked handling and retain existing ordering on stale, unavailable or timed-out features. Apply any trial within the same lexical tier and score tie after exact pubkey, npub and verified NIP-05 resolution. Preserve latest-sort and cursor behavior. An offset page can see a different candidate window and publication, so first measure a bounded first-page trial and check continuation before widening it. Measure the additional request-time feature lookup against the existing search budget, and use independent judgments to test whether changes help when audience semantics and other rank inputs are held constant.

## Race test policy (enforced in CI)

CI runs `make test-race-policy`, which executes:

- `go test -race ./...`

### Why this scope

- concurrency bugs are often package-boundary bugs, not just "hot spot" bugs
- blocking `-race` now covers `internal/query`, `internal/trust`, `internal/replay`, `cmd/api`, and other packages that previously relied on advisory coverage only
- the full-repo race suite remains fast enough to justify using it as a merge gate on this repository

For local parity on integration-backed packages such as `internal/store`, point tests at a running Postgres:

```bash
export TEST_DATABASE_URL=postgres://nostrmash:nostrmash@localhost:5432/nostrmash?sslmode=disable
make test-race-policy
```

## Coverage policy (enforced in CI)

CI runs `make coverage-policy`, which executes `scripts/coverage_check.sh` and enforces minimum coverage for:

- `./internal/api` >= `35%`
- `./internal/query` >= `25%`
- `./internal/store` >= `20%`
- `./internal/api_primal` >= `60%`

When a coverage profile is present (default `coverage.out`, or `COVERAGE_PROFILE=<path>`), the policy check consumes that profile directly instead of re-running package tests.

## Why this policy

- `internal/query` owns read orchestration logic and is a high-leverage failure point.
- `internal/store` owns data correctness and persistence behavior.
- `internal/api_primal` is a compatibility-heavy transport surface where regressions are easy to introduce.
- `internal/api` owns the native HTTP boundary and central request validation/error mapping.

This keeps the signal high by enforcing coverage where regressions are costly, without pushing contributors to write low-value tests just to raise a global number.

## Fuzz testing (targeted input surfaces)

Fuzzing is currently focused on high-risk input handling rather than broad, low-value coverage:

- cursor/token decoding in `internal/api` and `internal/api_primal`
- batch request body decoding for native + compatibility HTTP handlers
- WebSocket compatibility frame and request parsing helpers in `internal/api_primal`

Run targeted fuzzers locally with a bounded fuzz time:

```bash
go test ./internal/api -run=^$ -fuzz=FuzzDecodeEventCursor$ -fuzztime=20s
go test ./internal/api -run=^$ -fuzz=FuzzBatchGetEventsRequestDecoder$ -fuzztime=20s
go test ./internal/api -run=^$ -fuzz=FuzzBatchGetProfilesRequestDecoder$ -fuzztime=20s
go test ./internal/api_primal -run=^$ -fuzz=FuzzPrimalDecodeEventCursor$ -fuzztime=20s
go test ./internal/api_primal -run=^$ -fuzz=FuzzPrimalBatchGetEventsRequestDecoder$ -fuzztime=20s
go test ./internal/api_primal -run=^$ -fuzz=FuzzPrimalBatchGetUserInfosRequestDecoder$ -fuzztime=20s
go test ./internal/api_primal -run=^$ -fuzz=FuzzDecodeFrame$ -fuzztime=20s
go test ./internal/api_primal -run=^$ -fuzz=FuzzParseParameterizedReplaceableRefs$ -fuzztime=20s
go test ./internal/api_primal -run=^$ -fuzz=FuzzParseAndValidateDMResetAuth$ -fuzztime=20s
```

`go test -fuzz` runs one fuzz target at a time; pick the specific `Fuzz...` function you want to run.

If a fuzzer finds a crash or decoder regression, keep the fix narrow and add the minimized reproducer to the seed corpus in the fuzz test.

## Benchmarks (hot paths)

Benchmarks are targeted at representative hot paths:

- query assembly (`GetThreadWindow`, `GetUserInfos`)
- store-side tag expansion (`ExpandEventTags`)
- replay fixture loading (`loadFixtureFile`)
- derivation reference extraction (`deriveEventReferences`)
- derivation ID normalization (`normalizeUniqueIDs`)
- Primal WS cache-call handling (`thread_view`, `user_infos`)

Run the focused suite:

```bash
make benchmark-hot
```

Run selected groups:

```bash
make benchmark-query
make benchmark-ws
make benchmark-replay-derivation
```

For comparisons across branches, prefer repeatable runs such as:

```bash
go test -run=^$ -bench=BenchmarkServiceGetThreadWindow -benchmem -count=5 ./internal/query
```

Query service tests now prefer capability-shaped constructors (`NewThreadService`, `NewEventService`, `NewProfileService`) so test doubles only implement methods needed for that slice, instead of a large all-purpose reader mock.

Persist benchmark and optional load-test outputs for later comparison:

```bash
make perf-collect
```

See [`../benchmarks/README.md`](../benchmarks/README.md) for snapshot layout and `benchstat` comparison examples.
Use [`performance.md`](performance.md) to choose the hot-path benchmark/load scenario to run for your change.

Regression-protection helpers for expensive/fragile paths:

```bash
make benchmark-protected
make perf-protect-collect
make perf-protect-compare BASELINE_DIR=benchmarks/history/protection/<older> CURRENT_DIR=benchmarks/history/protection/<newer>
```

Notes:

- `perf-protect-collect` stores a protected-only benchmark snapshot (`PERF_COLLECT_SCOPE=protected`).
- `perf-protect-compare` computes median `ns/op` deltas for the protected benchmark set and writes `benchmarks/compare/protected-summary.{md,json}`. The report includes the suite's median shift so a runner-wide move is visible. A benchmark counts as a regression only when it is slower than `PROTECTED_HISTORY_FACTOR` (default 1.75×) the median of the recent history in `PROTECTED_HISTORY_FILE`, or slower than that factor times the baseline snapshot when no history file is set. A benchmark that got faster, or that merely lagged a runner-wide speedup, does not fail.
- local compare is advisory by default; set `FAIL_ON_REGRESSION=1` to make local compare exit non-zero when the history-band gate fails. Pass `PROTECTED_HISTORY_FILE=benchmarks/history/protection/history.ndjson` to use the committed history seed.

Protected benchmark set currently focuses on:

- thread assembly (`BenchmarkServiceGetThreadWindow`)
- batch/profile read assembly (`BenchmarkServiceGetUserInfos`, `BenchmarkServiceGetEventBatch`)
- compatibility-heavy WS cache handling (`BenchmarkWSGatewayDispatchCacheCallThreadView`, `BenchmarkWSGatewayDispatchCacheCallUserInfos`)
- replay/rebuild hot functions (`BenchmarkLoadFixtureFile`, `BenchmarkDeriveEventReferences`)
- derivation normalization (`BenchmarkNormalizeUniqueIDs`)

## Load tests (repeatable scenarios)

Repeatable load-test scenarios live under [`../loadtest`](../loadtest):

- API read pressure (`thread` / `event` / `profile` + batch paths)
- worker throughput pressure (metrics sampling, optional rebuild trigger)
- ingest throughput pressure (replay fixture amplification)
- replay + rebuild overlap pressure

Run scenario wrappers via Makefile:

```bash
make loadtest
make loadtest-api
make loadtest-worker
make loadtest-ingest
make loadtest-replay-rebuild
```

The authoritative runbook for prerequisites, environment knobs, outputs, and interpretation is [`../loadtest/README.md`](../loadtest/README.md).

To preserve load-test outputs with a benchmark snapshot in one run:

```bash
PERF_COLLECT_INCLUDE_LOADTEST=1 make perf-collect
```

## Relationship witness replay

Use a disposable PostgreSQL instance and run:

```bash
go test ./internal/store/read -run '^TestRelationshipWitnessReplay$' -bench '^BenchmarkRelationshipWitnessReplay$' -benchtime=5x -benchmem
```

The test-only prototype revalidates a bounded set of previously verified directed outcomes in one PostgreSQL statement. Each witness contains the source and target, its expected present or absent outcome, and the accepted source event ID from an earlier signed-evidence check. The application must own these witnesses. A client assertion is insufficient.

The read uses the existing capped latest-accepted-event lookup and probes the replaceable coordinate, contact-list projection and edge provenance. It compares current membership for both expected outcomes, including a repair that changes a projection under the same event ID. The already-verified source payload is immutable under its event ID and is not parsed again. A repair of canonical payload storage would invalidate prior proofs and require full verification. The result accounts for every requested witness or fails. Changed and inconsistent pairs require fresh signed-evidence verification.

The benchmark covers 2,000 and 8,000 pairs with distinct authors and one shared 3,000-degree author. PostgreSQL generic plan selection timed out on the 8,000-distinct workload with the 1.5-second guard. Per-request planning avoids that observed failure. These fixture limits do not establish production capacity. Measure cold and warm plans, CPU, memory, queue pressure and concurrent batch behavior on representative data before exposing a larger supported workflow.

A production consumer still needs a bounded authenticated contract and durable ownership of the candidate-set identity, verified witnesses, checkpoint expiry and pending work. Final approval must revalidate all decision-relevant witnesses in one snapshot, then bind that decision to the exact candidate set and an idempotent final action. Commits after the revalidation snapshot can change local evidence. The customer policy must define the permitted decision boundary and revalidation after a delayed or restarted finalization. The experiment adds no storage or endpoint and does not change current SmartFlowSocial limits.

## Contract drift (routes vs OpenAPI)

Route ownership is centralized in `cmd/api/routes.go`. The API server and the contract-drift test both consume this same route declaration set.

Run the drift check:

```bash
make contract-drift
```

This verifies each contract-owned route pattern (`METHOD /path`) is represented in `docs/openapi.yaml` with the matching HTTP method.
The policy is intentionally one-way: route declarations own the runtime surface, and OpenAPI must cover that surface.

Published consumer fixtures live in `docs/contracts/fixtures`. `go test ./internal/api -run 'TestPublishedContractFixturesMatchOpenAPI|TestHandlerContractsMatchOpenAPI|TestBatchNoteCountsHandlerMatchesOpenAPI|TestWeeklyAnalyticsHandlerMatchesOpenAPI'` checks fixtures and live handler responses against the current OpenAPI response schemas. `python3 scripts/release/publish-contract.py` writes the same specification and fixtures under `dist/contracts/<source-sha>/` and refuses a `--source-sha` that does not match `HEAD`.

## Lint policy (blocking)

Linting is intentionally high-signal and blocking in CI.

Run locally:

```bash
make lint
```

The lint stack focuses on correctness and maintainability (`govet`, `staticcheck`, `errcheck`, `ineffassign`, `unused`, `revive`, `gosec`, `misspell`) plus dependency-policy checks (`depguard`) for key architecture boundaries.

## CI-enforced gates

The current CI workflow enforces:

- `make fmt-check`
- `make imports-check`
- `make lint`
- `go mod verify`
- `make vulncheck`
- coverage profile generation (`go test -covermode=atomic -coverprofile=coverage.out ./...`, equivalent to the coverage-producing part of `make cover`)
- `make coverage-policy`
- `make test-race-policy`
- `make contract-drift`
- `make rules-check`
- `make configdoc-check`
- `make build`

## Advisory Deep Confidence workflow

For broader, higher-cost confidence checks that should not block normal PR flow, use the `Deep Confidence` GitHub workflow.

It runs a scheduled advisory pass with a full coverage profile + policy check and uploads artifacts for inspection.

Contributor workflow and PR expectations are in [`../CONTRIBUTING.md`](../CONTRIBUTING.md).

## Local commands

Containerized parity path (recommended for contributors/reviewers who want reproducible verification independent of host toolchain):

```bash
make verify-docker
```

What it does:

- runs verification inside the pinned verify container image
- provisions an isolated Postgres sidecar for integration-backed checks
- executes `make verify-local` (the same blocking checks used by CI gates)
- tears down the temporary verification stack automatically

Use native verify when you are iterating locally and already have Go `1.26.12` + Postgres aligned:

```bash
make verify-local
```

Run race policy checks (same scope as CI):

```bash
make test-race-policy
```

You should run this before opening/updating a PR when touching:

- worker/job execution logic
- relay ingest/session code
- store read/write paths
- Primal compatibility and WebSocket gateway behavior

Run the same policy as CI:

```bash
make coverage-policy
```

For full CI parity on the `internal/store` threshold, point tests at a running Postgres:

```bash
export TEST_DATABASE_URL=postgres://nostrmash:nostrmash@localhost:5432/nostrmash?sslmode=disable
make coverage-policy
```

Run full quality checks:

```bash
make ci
```

Run full quality checks with automatic cleanup of verification artifacts (native host path):

```bash
make verify-local
```

Example quick path for an API contract change:

```bash
go test ./internal/api ./internal/api_primal
make contract-drift
make ci
```

If a package fails the threshold, add or improve tests in that package around meaningful behaviors (error paths, branching logic, and compatibility-sensitive flows).

Policy references:

- contributor workflow and PR expectations: [`../CONTRIBUTING.md`](../CONTRIBUTING.md)
- release validation expectations: [`../RELEASE.md`](../RELEASE.md)
