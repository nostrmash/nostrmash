# Migration Safety Guide

Use this page when a change affects schema, rebuild posture, startup safety, or rollback assumptions. Migration design is part of the production surface, not a side task.

Use this guide with:

- `../RELEASE.md` for release/rollback notes
- `operations.md` for runtime validation and incident triage
- `../VERSIONING.md` and `compatibility.md` when schema changes alter external behavior

## Who applies migrations

There are two supported modes, controlled by `MIGRATE_ON_BOOT` (default `true`):

- **Migrate on boot** (default, dev/test): every service applies pending embedded migrations during startup, serialized by a Postgres advisory lock. Simple, but a slow migration blocks boot and can be killed mid-flight by container health checks.
- **Dedicated migrate step** (production): the one-shot `cmd/migrate` binary applies all pending migrations and exits; serving processes boot with `MIGRATE_ON_BOOT=false` and only *wait* (up to 5 minutes, polling the `schema_migrations_audit` table) until the schema reaches head, then proceed. The Coolify compose file wires this up: a `migrate` service runs first and api/ingestor/worker/trust_worker `depends_on` its successful completion.

Run the migrate step manually with:

```bash
DATABASE_URL=postgres://... go run ./cmd/migrate   # or /app/migrate in the container image
```

A process booting with `MIGRATE_ON_BOOT=false` against a schema that never reaches head fails after the wait timeout with the list of pending migrations, rather than serving against a stale schema.

## Choosing the right rollout posture

| Change shape | Default posture |
| --- | --- |
| Additive table/column/index | normal release, still verify boot and runtime health |
| Hot-table rewrite or large index build | staged rollout plus rehearsal when feasible |
| Queue/checkpoint/rebuild-state change | treat as high risk and pair with explicit rollback notes |
| Irreversible data transformation | require operator communication and a deliberate cutover plan |

## Safety rules

- **Append-only migration history**: never edit or reorder old migration files once applied in any environment.
- **Prefer additive changes first**: add new tables/columns/indexes before removing old structures.
- **Avoid long blocking operations in one step**: split risky backfills or large index/table changes into staged releases.
- **Keep rollout reversible at release level**: if full DB rollback is not realistic, make application rollout/rollback safe by avoiding immediate destructive schema changes.
- **Document operational impact** in release notes when migrations can change boot time, lock behavior, storage growth, or rebuild/job throughput.

## Rollback-aware practices

Schema rollback is often harder than binary rollback. Plan for this explicitly:

1. **Expand phase**: introduce schema additions that old and new binaries can both tolerate.
2. **Switch phase**: ship binaries that read/write the new shape while preserving compatibility where possible.
3. **Contract phase**: only remove legacy columns/indexes/tables in a later release after operational confirmation.

For changes that cannot be expanded/contracted cleanly (for example, major table rewrites), use staged rollout and explicit operator communication before cutover.

Example mental model:

- if old and new binaries can safely coexist, prefer expand/contract
- if they cannot, treat the migration as a release event, not just a schema patch

## Changes requiring extra scrutiny

- large index builds or table rewrites on hot tables
- changes to queue/job state tables
- changes affecting checkpoint durability or replay/rebuild surfaces
- irreversible data transformations
- anything that can materially increase startup migration time

For these changes, require:

- staging-like rehearsal with representative data volume when feasible
- explicit rollback notes in `RELEASE.md` output
- post-release monitoring focus via `docs/operations.md`

## Operational validation checklist

After deploying schema changes:

- verify all services boot cleanly (`/health`, `/ready`)
- inspect queue/job and checkpoint behavior (`GET /admin/v1/jobs`, `GET /admin/v1/relays`)
- inspect derivation/rebuild state (`GET /admin/v1/derivation-versions`, `GET /admin/v1/rebuilds`)
- watch DB/pool saturation and operation error metrics for regressions

## Contributor checklist for migration PRs

For migration-related changes, include in PR description:

1. Migration risk class (low/medium/high) and why.
2. Rollout order assumptions (single-step vs staged).
3. Rollback posture (binary-only vs requires operator action).
4. Validation evidence from staging-like environment when change is high risk.

## Scope limits

- This project does **not** promise instant reversible down-migrations for every change.
- Safety is achieved through phased schema design, staged rollout, and operational readiness rather than aggressive automatic rollback tooling.


Migration 000153 adds nullable current public adoption counts and a snapshot timestamp. A successful Relay Intelligence statistics refresh publishes them together. The old Popular Relays request path is available during the worker upgrade. The first upgraded refresh builds the scoped snapshot without waiting for the normal refresh interval.

Migration 000158 adds compact follow-notification receipts. Each SHA-256 receipt
identifies one recipient and source event across replays. Old workers can run
during rollout or rollback. The compatibility trigger shares receipts with them.
After upgrading all workers, run `psql -X -f scripts/ops/compact-follow-notifications.sql`
against the application database. The script commits in 5,000-row batches and
can be rerun after interruption. It preserves unread counts, seen timestamps,
and notification history. Monitor disk headroom, WAL, and write latency while it
runs. Normal vacuum makes the freed table space available to PostgreSQL.

Migration 000160 parks a completed tie-repair pass, switches deletion
discovery to per-insert notices, and builds `idx_relay_config_heads_needs_reconcile`.
That index locks `relay_config_heads` while it is built. The migration disables
`statement_timeout` and `lock_timeout` for its own transaction. Rolling back
the worker binary is safe: the previous worker calls the same
`repair_replaceable_tie` signature, and it does not read the new notice table.

Migration 000161 builds `idx_reply_contributions_target_page` so a profile
reply-score page is a short index range, and drops the narrower
`idx_reply_contributions_target_pubkey_created` index that it covers. The
build locks `reply_count_contributions`. The migration disables
`statement_timeout` and `lock_timeout` for its own transaction. Rolling back
the worker binary is safe: the previous worker still filters the same rows,
and it can use the new index.

Migration 000162 builds `idx_search_documents_note_trim`, a partial index of
the note documents whose body is still longer than 280 characters, in
freshness order. The search-document trim reads its pages from this index. It
also adds the `search_documents_trim` row to `retention_scan_cursor` and a
`search_documents_orphans` row to `worker_maintenance_schedule`, because orphan
pruning now has its own schedule. The build locks `search_documents` against
writes, so on a large database build the index with `CREATE INDEX CONCURRENTLY`
before deploying. The migration then finds the valid index and takes no lock
on the table. It fails if the index exists but is not valid, which means a
concurrent build is still running or has failed: wait for the build, or drop
the index and build it again, then redeploy. The migration disables
`statement_timeout` and `lock_timeout` for its own transaction.
Rolling back the worker binary is safe: the previous worker ignores the index
and both new rows.

Migration 000165 adds compact correction evidence for measured notes and article
revisions. Enrollment requires a post to be at least two days inside the raw
retention boundary when captured. The retention worker preserves one source ID,
signer, signed and observed timestamps, target, metric, and value per contribution
in the first 30 days. It finalizes saved measurements after 120 days and removes
the compact evidence. Archived measurements keep their recorded coverage.

Deploy the API and worker from the same revision. Rolling back the API is
compatible with the additive schema. Keep a worker that preserves this evidence
running if the API rolls back. An older worker can delete raw events without
preserving them, leaving gaps in enrolled windows. Inspect the two replay tables
in admin storage and the `close_creator_age_replay` database operation metric.

Migration 000166 adds the requested lower bound for a live relay's latest
end-of-stored-events acknowledgement. The ingestor records it for the primary
subscription after handing preceding frames to the ingestion handler. This
is a transport observation for one subscription. Analytics coverage still
depends on the indexed scope and completed projections. Rolling back the
services leaves the optional column in place.

Migration 000167 stores uninterrupted primary live subscription intervals.
The API intersects those intervals across the enabled relays configured for
live ingestion. Reconnect gaps, expired evidence, and unresolved event
projections leave affected periods provisional. The ingestor starts recording
new intervals after deployment. Earlier acknowledgements do not backfill them.
Rolling the services back leaves the new table and read function available.
