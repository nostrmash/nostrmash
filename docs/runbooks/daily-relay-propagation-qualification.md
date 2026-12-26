# Daily relay propagation qualification

The daily statement attaches the kind histogram after aggregating sightings by relay, following the SQL change in [#247](https://github.com/nostrmash/nostrmash/pull/247). The remaining #247 changes are outside this work order. The daily transaction uses UTC for propagation, overlap and the associated analytics. One transaction owns the daily write lane across replicas, checks the marker inside the lock, and inserts the marker only after every phase succeeds. A committed day stays frozen. A sighting committed late can contribute to a still-unpublished day if it is visible to the aggregation when it runs.

The home and daily phases run sequentially in the existing worker. The daily phase gets its own 90-second deadline, attempt metrics and 10-, 20-, then 30-minute capped backoff. UTC rollover clears the backoff for the next eligible day. A competing writer defers to the next regular tick. The successful day and yesterday's completion come from durable rows, including on restart.

## Disposable PostgreSQL evidence

Run with a disposable PostgreSQL 18 database and `work_mem=64MB`, `temp_file_limit=64MB`, and `deadlock_timeout=1s`. The large comparison opens a 512 MiB cap inside the disposable reference transaction only, after reproducing the production failure at 64 MiB. The production query and complete publication use the original cap.

```sh
go test ./internal/derivation -run 'Test(DailyPropagation|EcosystemDaily|RefreshEcosystem|RefreshRelayWindow)' -v -count=1
go test ./internal/worker/runtime -run 'Test(EcosystemDaily|RefreshRelayWindow)' -count=1
```

Local PostgreSQL 18.7 Alpine applied the repository migrations. The large fixture contains 75,000 events, roughly 183,000 in-day sightings, 18 relays with skew toward one relay, repeated authors, 83 generated addressable kinds plus notes, active and expired probe identities, and out-of-day and invalid-latency observations.

| Fixture | Baseline at 64 MiB | Baseline at reference cap | Candidate at 64 MiB | Bidirectional `EXCEPT ALL` |
|---|---|---|---|---|
| 300 events, empty trust graph | 5.2 ms | Same run | 2.4 ms, no executor spill | 0 differences |
| 75,000 events, populated trust graph | SQLSTATE 53400 | 2,269 ms, 328,640 KiB external sort, 41,085 temp blocks written | 362 ms, 0 executor temp blocks, 0 explicit staging bytes | 0 differences |

The large full daily transaction committed in 504 ms. The SQL plans are printed by the fixture. The old plan sorted the repeated JSONB histogram with every sighting. The candidate sorts by the relay key, then joins the histogram at relay cardinality. The PostgreSQL tests cover three simulated UTC boundaries, a non-UTC client, sparse output, exact interpolated percentiles, late sighting after publication, overlapping workers, and failure on the final marker insert. The fault leaves the previous day readable, rolls back the new day's rows, and leaves home refresh healthy. The tested schedule limits deterministic retry frequency.

## Production read-back and rollback

Run the read-only gap checker using the authorized operational connection. Begin with December 25 and check through the latest complete UTC day. A marker with zero propagation rows can be valid when a complete input day contains no eligible sightings.

```sh
psql -X -v first_day=2026-12-25 -v last_day=2026-12-25 -f scripts/ops/check-ecosystem-daily-gaps.sql
```

```sql
SELECT snapshot_label, computed_at, now() - computed_at AS age
FROM relay_window_snapshots
WHERE snapshot_label = 'home_window_24h';

SELECT day, computed_at, computed_at - ((day + 1)::timestamp AT TIME ZONE 'UTC') AS publication_delay
FROM ecosystem_daily_rollup
WHERE day BETWEEN (now() AT TIME ZONE 'UTC')::date - 7
              AND (now() AT TIME ZONE 'UTC')::date - 1
ORDER BY day;
```

- `nostrmash_ecosystem_daily_yesterday_complete` should be 1 by 01:00 UTC. Read the bounded SQL ledger for gaps after rollover.
- Compare `increase(nostrmash_ecosystem_daily_attempts_total{result="error"}[1h])` and `nostrmash_relay_window_snapshot_age_seconds` independently. Match database log events for 53400 to the daily statement and check worker queue age and throughput.
- Require three production UTC boundaries followed by the programme's seven-day observation window. Roll back on any parity difference, missing committed marker for a fully covered day, renewed spill, sustained queue impact, or durations that threaten the 90-second budget. Preserve the last committed output. Production qualification and rollback belong to the programme coordinator.

## Separately authorized repair of one missing day

1. Save the gap check and identify the original eligible UTC interval and a recoverable, consistent observation point after its end. Obtain the coordinator's explicit approval for that day, target generation and source receipt before any targeting write. A prior home snapshot, an hourly watermark, or nonzero input rows is diagnostic evidence only.
2. On a disposable point-in-time restore or equally complete verified source, reconcile ingestion coverage and replay gaps for the full UTC interval against upstream delivery and captured watermarks. Reconcile retained event and sighting identifiers against independent custody evidence. Check late arrivals, canonical deletions, probe identity validity at the chosen observation point, the trust snapshot, and the registry as of that point. A restore after a destructive purge needs independent proof that the relevant inputs survived. If any input is unverifiable, record the gap with the missing evidence and stop.
3. Run the exact optimized propagation and overlap statements for that one UTC day on that isolated source. Keep the 64 MiB runtime cap and the 90-second budget. Pin time-dependent probe filtering to the verified as-of instant when running on historical inputs. Export only the dated aggregate outputs. Record source identity, UTC day, observation point, build SHA, row counts, and bidirectional `EXCEPT ALL` results against the reference before approving any import. Use no production raw event exports.
4. Stage the two approved aggregates in temporary tables matching `relay_propagation_daily` and `relay_overlap_daily` and use the transaction below. Run the approved import once and verify it by re-running the same transaction. An already-present identical output is a no-op. If existing rows differ, stop for adjudication. The import is deliberately limited to the two relay products. A complete `ecosystem_daily_rollup` marker additionally requires independently verified, as-of outputs for every daily analytics stage. An incomplete ecosystem day remains visible in the gap audit, alongside the separate repair receipt. Preserve existing publications, including later days and current rolling analytics.

The operator supplies `repair_day`, `expected_generation`, `expected_digest`, and the two independently approved row counts from the reviewed receipt. This transaction template assumes the operator has already staged `pg_temp.approved_propagation` and `pg_temp.approved_overlap` in the same `psql -X` session. Use the existing runtime write authority and artifacts for the approved day only.

```sql
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL statement_timeout = '90s';

SELECT pg_try_advisory_xact_lock(hashtext('nostrmash-ecosystem-daily')) AS locked \gset
\if :locked
\else
ROLLBACK;
\echo Daily publisher already owns the write lane
SELECT 1 / 0;
\endif

SELECT generation = :'expected_generation'::bigint
       AND digest IS NOT DISTINCT FROM nullif(:'expected_digest', '') AS authorized
FROM lifecycle_claim_canonical_write() \gset
\if :authorized
\else
ROLLBACK;
\echo Lifecycle authority changed
SELECT 1 / 0;
\endif

SELECT (:'repair_day'::date < CURRENT_DATE
        AND NOT EXISTS (SELECT FROM ecosystem_daily_rollup WHERE day = :'repair_day'::date)
        AND (SELECT count(*) FROM pg_temp.approved_propagation) = :'expected_propagation_rows'::bigint
        AND (SELECT count(*) FROM pg_temp.approved_overlap) = :'expected_overlap_rows'::bigint
        AND NOT EXISTS (SELECT FROM pg_temp.approved_propagation WHERE day IS DISTINCT FROM :'repair_day'::date)
        AND NOT EXISTS (SELECT FROM pg_temp.approved_overlap WHERE day IS DISTINCT FROM :'repair_day'::date)
        AND NOT EXISTS (
            SELECT * FROM relay_propagation_daily WHERE day = :'repair_day'::date
            EXCEPT ALL TABLE pg_temp.approved_propagation
        )
        AND NOT EXISTS (
            SELECT * FROM relay_overlap_daily WHERE day = :'repair_day'::date
            EXCEPT ALL TABLE pg_temp.approved_overlap
        )) AS ready \gset
\if :ready
\else
ROLLBACK;
\echo Staging or existing rows disagree with the approved repair
SELECT 1 / 0;
\endif

INSERT INTO relay_propagation_daily SELECT * FROM pg_temp.approved_propagation
ON CONFLICT (day, relay_url) DO NOTHING;
INSERT INTO relay_overlap_daily SELECT * FROM pg_temp.approved_overlap
ON CONFLICT (day, relay_a, relay_b) DO NOTHING;

SELECT (NOT EXISTS (
            TABLE pg_temp.approved_propagation EXCEPT ALL
            SELECT * FROM relay_propagation_daily WHERE day = :'repair_day'::date)
        AND NOT EXISTS (
            TABLE pg_temp.approved_overlap EXCEPT ALL
            SELECT * FROM relay_overlap_daily WHERE day = :'repair_day'::date)) AS matches \gset
\if :matches
COMMIT;
\else
ROLLBACK;
\echo Repaired rows differ from the approved staging
SELECT 1 / 0;
\endif
```

To certify a full ecosystem day, independently reconstruct the day-keyed analytics as of the same observation point and compare all expected artifacts with the destination. Prepare a single reviewed transaction that reconciles the complete day and publishes its marker after every check. The weekday/hour zap counts are additive and require proof of whether the day's contribution is already included before any delta is applied. The latest hashtag momentum and cohort rows can reflect later days, so a historical import must preserve those later values. If those contributions or any dated inputs cannot be verified, keep the full-day marker absent. The relay-only transaction above was rehearsed on a migrated disposable database and inserted one row per table the first time and zero on the repeat. The gap checker continued to report the missing full-day marker.

Record the transaction result and compare exact dated rows in a read-only follow-up. Stop on any source, authority, parity or resource disagreement. If rollback of an approved import is necessary, use the captured before-image and a new authorization for that day.
