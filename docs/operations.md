# Operations

Use this page when you are running NostrMash in production or under pressure. Boot validation, health checks, incident triage, rebuild recovery, trust runs, and operator-facing workflows all live here. Use [../README.md](../README.md) for first boot and [observability.md](observability.md) when you need the fuller telemetry catalog.

What this page owns:

- runtime checklists and first-response flow
- interpretation of admin endpoints and operational states
- alert response playbooks
- operator expectations for rebuilds, trust runs, invalid events, and curated data

What it does not try to be:

- a full environment-variable reference; use [configuration.md](configuration.md)
- the full metrics and tracing catalog; use [observability.md](observability.md)
- migration or compatibility policy; use [migrations.md](migrations.md) and [compatibility.md](compatibility.md)

## On this page

- [Operator checklist](#operator-checklist)
- [Running the stack](#running-the-stack)
- [Health and readiness](#health-and-readiness)
- [Key operational concepts](#key-operational-concepts)
- [What to inspect first](#what-to-inspect-first)
- [Troubleshooting flow](#troubleshooting-flow)
- [Backup and restore cautions](#backup-and-restore-cautions)
- [Storage reclamation](#storage-reclamation)
- [SLO-driven triage](#slo-driven-triage)
- [Alert response playbook](#alert-response-playbook)
- [Debug and build identity](#debug-and-build-identity)
- [Trust-bounded ingest rollout](#trust-bounded-ingest-rollout)
- [Open Ranking provider](#open-ranking-provider)
- [Relay intelligence](#relay-intelligence)
- [Contributor handoff checklist](#contributor-handoff-checklist)

## Operator checklist

Start here before diving deeper:

1. Check `GET /health` and `GET /ready`.
2. Check `GET /admin/v1/system` if admin auth is configured.
3. Check `GET /admin/v1/relays` for checkpoint freshness and relay state.
4. Check `GET /admin/v1/jobs` for backlog, retries, and dead jobs.
5. Check `GET /admin/v1/invalid-events` if validation behavior looks off.
6. Check `GET /admin/v1/derivation-versions` and `GET /admin/v1/rebuilds` if projections look stale.

```mermaid
%%{init: {"theme":"base","themeVariables":{"fontFamily":"-apple-system, BlinkMacSystemFont, Segoe UI, sans-serif","primaryColor":"#eff6ff","primaryTextColor":"#0f172a","primaryBorderColor":"#93c5fd","lineColor":"#2563eb","secondaryColor":"#ecfeff","secondaryTextColor":"#0f172a","secondaryBorderColor":"#67e8f9","tertiaryColor":"#f0fdf4","tertiaryTextColor":"#0f172a","tertiaryBorderColor":"#86efac","clusterBkg":"#ffffff","clusterBorder":"#dbe7f5","mainBkg":"#ffffff","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":30,"rankSpacing":42,"htmlLabels":false}}}%%
flowchart LR
    Incident[Incident observed] --> Health{Health or readiness failing?}
    Health -->|"Yes"| SystemCheck[Check /admin/v1/system]
    Health -->|"No"| Freshness{Ingest stale or read stale?}
    SystemCheck --> RelayCheck[Inspect relays and jobs]
    Freshness -->|"Ingest or stale data"| RelayCheck
    Freshness -->|"Projection or read issue"| RebuildCheck[Inspect rebuilds and versions]
    RelayCheck --> NextSignals[Use metrics, logs, and traces]
    RebuildCheck --> NextSignals

    classDef support fill:#f8fafc,stroke:#cbd5e1,color:#0f172a;
    classDef decision fill:#eff6ff,stroke:#93c5fd,color:#0f172a;
    classDef action fill:#ecfeff,stroke:#67e8f9,color:#0f172a;
    classDef outcome fill:#f0fdf4,stroke:#86efac,color:#0f172a;

    class Incident support;
    class Health,Freshness decision;
    class SystemCheck,RelayCheck,RebuildCheck action;
    class NextSignals outcome;
```

### Example: service looks stale

Use this sequence when the API is up but the data feels behind:

1. Check `GET /ready` to make sure the API still has database connectivity.
2. Check `GET /admin/v1/relays` for stale checkpoints or relay errors.
3. Check `GET /admin/v1/jobs` for backlog, retries, or dead jobs that would slow projection freshness.
4. If raw events appear current but product-facing reads still lag, inspect `GET /admin/v1/derivation-versions` and `GET /admin/v1/rebuilds`.
5. Use [observability.md](observability.md) to decide whether the issue is ingest freshness, queue pressure, DB saturation, or a failing derivation path.

## Trust-bounded ingest rollout

Use this section when enabling the storage-bounding layer after deploy. Full design: [architecture/trust-bounded-ingest.md](architecture/trust-bounded-ingest.md).

### Architecture at a glance

1. **`trust_worker`** writes seeds → refreshes `trust_graph_snapshot` → runs global trust scores.
2. **`ingestor`** loads the snapshot into memory and gates authored kinds `1`/`4`/`5`/`20`/`21`/`22`/`1984`/`9802`/`10000`/`10001`/`10003`/`30000`/`30023`/`30311`/`34235`/`34236` (author), kind `1111` (stored NIP-22 root, else author), and kinds `6`/`7`/`16`/`9735` (target-exists) before canonical writes.
3. **`worker`** purges raw engagement events older than ~32 days (lifetime counters survive).

### Required env vars (production)

Set these on the relevant Coolify services or in your Compose env blocks.

**Shared (all services that load trust policy):**

```bash
# Comma-separated hex pubkeys — your WoT roots. Required before trusted_only gate.
TRUST_SEED_PUBKEYS=<hex_pubkey>,<hex_pubkey>
```

**`trust_worker` service:**

```bash
TRUST_GRAPH_SNAPSHOT_REFRESH_INTERVAL=30m
TRUST_RUN_INTERVAL=1h
TRUST_ENABLE_SCORE_COMPUTE=true
# Optional: seeded neighborhoods between compute and promote (default off)
# TRUST_ENABLE_NEIGHBORHOODS=true
# TRUST_NEIGHBORHOOD_MAX_MEMBERS=5000
# Optional: seed-anchored global rank (TrustRank teleport to trust_seeds, default off)
# TRUST_ENABLE_SEED_TELEPORT=true

# Worker: weight discovery engagement by trust-graph proximity (default off).
# Per-engager dedup and author self-engagement exclusion always apply.
# TRUST_DISCOVERY_ENGAGEMENT_WEIGHTING=true
# TRUST_DISCOVERY_ENGAGEMENT_UNTRUSTED_WEIGHT=0
```

**`ingestor` service — phase 1 (shadow, default):**

```bash
INGESTOR_TRUST_GATE_MODE=open
INGESTOR_TRUST_GATE_MAX_HOPS=2
INGESTOR_TRUST_GATE_REFRESH_INTERVAL=2m
```

**`ingestor` service — phase 2 (enforce, after warmup):**

```bash
INGESTOR_TRUST_GATE_MODE=trusted_only
```

**`worker` service (engagement retention, on by default):**

```bash
WORKER_RETENTION_ENGAGEMENT_ENABLED=true
WORKER_RETENTION_ENGAGEMENT_MAX_AGE=768h
WORKER_RETENTION_ENGAGEMENT_DEAD_GRACE=168h
WORKER_RETENTION_ENGAGEMENT_RUN_INTERVAL=1h
WORKER_RETENTION_ENGAGEMENT_DELETE_BATCH_LIMIT=2000
```

**`worker` service (superseded replaceable retention, on by default):**

```bash
WORKER_RETENTION_REPLACEABLE_ENABLED=true
WORKER_RETENTION_REPLACEABLE_MIN_AGE=24h
WORKER_RETENTION_REPLACEABLE_DEAD_GRACE=168h
WORKER_RETENTION_REPLACEABLE_RUN_INTERVAL=1h
WORKER_RETENTION_REPLACEABLE_DELETE_BATCH_LIMIT=2000
```

Purges raw replaceable events (kinds `0`/`3`/`10002`) once a newer version wins. The current winner and the latest-version projections (`contact_lists_latest`, `relay_lists_latest`, `profiles_latest`, `replaceable_state`) are never touched.

**`worker` service (processed deletion retention, on by default):**

```bash
WORKER_RETENTION_DELETION_ENABLED=true
WORKER_RETENTION_DELETION_MAX_AGE=336h
WORKER_RETENTION_DELETION_DEAD_GRACE=168h
WORKER_RETENTION_DELETION_RUN_INTERVAL=1h
WORKER_RETENTION_DELETION_DELETE_BATCH_LIMIT=2000
```

Purges raw deletion events (kind `5`) after their derivation completes. The distilled `deletion_events` tombstone ledger survives (migration `000050` dropped the `events` FK cascade), so DM/parity deletion knowledge is preserved while the high-volume raw rows and their tags are reclaimed.

### Rollout checklist

**Before first deploy**

1. Choose `TRUST_SEED_PUBKEYS` (at least one well-connected pubkey you trust).
2. Confirm `trust_worker`, `ingestor`, and `worker` share the same `DATABASE_URL`.
3. Leave `INGESTOR_TRUST_GATE_MODE=open` for the first deploy.

**After deploy (shadow period, ~24–48h)**

1. Check `trust_worker` logs for `trust_seed_reconcile_completed` and `trust_graph_snapshot_refreshed`.
2. On ingestor metrics (`METRICS_ADDR`, default `:9090`):
   - `nostrmash_ingest_trusted_set_loaded` should be `1`
   - `nostrmash_ingest_trusted_set_size` should be ≥ seed count (grows as kind-3 edges arrive)
   - `nostrmash_ingest_gate_decisions_total{decision="shadow_reject"}` shows what would be dropped
3. Confirm disk/`events` growth is slowing relative to pre-gate baseline.
4. Confirm worker logs show `engagement_retention_enabled`.

**Flip to enforce**

1. Set `INGESTOR_TRUST_GATE_MODE=trusted_only` on the ingestor and restart.
2. Watch `reject_untrusted_author` and `reject_missing_target` gate decisions — non-zero is expected.
3. Sustained `fail_closed` means the trusted set never loaded; check DB connectivity and `trust_graph_snapshot` before staying in enforce mode.

**Ongoing**

- `nostrmash_retention_purged_rows_total{target="engagement_events"}` — ticks when eligible rows exist.
- `nostrmash_retention_purged_rows_total{target="replaceable_events"}` — superseded kind `0`/`3`/`10002` versions purged; large initial burn-down on first deploy, then low steady-state.
- `nostrmash_retention_purged_rows_total{target="deletion_events"}` — processed kind `5` raw events purged; tombstone ledger rows survive.
- `nostrmash_ingest_trusted_set_age_seconds` — alert if stale (see observability doc).
- `nostrmash_trust_active_snapshot_age_seconds` — global score freshness (separate from gate snapshot).

### Deployment artifact retention

Before a rollout, verify the live image revision using the runtime build marker
and resolve the serving image to its exact Docker image ID. Give the healthy
release a distinct rollback tag before replacing Coolify's rolling tag.
Include the edge image and record the deployment revision and compatible
schema. A controller cleanup can remove an untagged former image immediately
after a successful rollout. If the image is already absent, retain the
verified source revision and existing build or redeployment path in the
rollback record.

After a successful rollout, inventory deployment artifacts from the production
host with `scripts/ops/inventory-release-images.py`. Supply the verified data
mount and exact image IDs for the current release, the last schema-compatible
rollback release and any staged release. Keep the corresponding edge image,
deployment configuration and protected recovery material.

The inventory checks running and stopped container references and all image
aliases. It rejects tag or digest remapping during inspection even if the image
IDs stay the same. Include the app and edge IDs via repeated `--retain-image`.
Only give `--review-tag` for explicitly identified superseded NostrMash
programme tags. Supply `--review-digest` only for an individually verified
NostrMash repository reference. A candidate with an unreviewed alias or digest,
an external repository alias or a retained image ID stays protected. Before a
separate removal decision, check Coolify's deployment history and the current
rollback procedure.
Repeat the inventory after the rollout completes and no build is in progress.
Resolve additions at the next successful rollout review rather than retaining
every intermediate build.

#### Recover guarded hydration on the current release

Use the production environment of the epoch Compose application. Save the
running source revision and pin and inventory both serving image IDs before
changing flags. Keep the profile admission socket configured for API and
ingestor. Keep the API mount read-only, the ingestor mount writable and
`API_RELAY_FALLBACK_READ_ONLY=true`.

| Recovery mode | `NOSTRMASH_EVENT_ADMISSION_ENABLED` | `NOSTRMASH_THREAD_ADMISSION_ENABLED` |
|---|---|---|
| Direct public kind-1 and primary note summary persistence, local threads | `true` | `false` |
| Read-only event fallback and local threads | `false` | `false` |

The primary note summary uses guarded admission for recovered public kind-1
notes. Protected notes, unconfirmed relay receipts, and summary references
continue through read-through checks. Successful admission should turn the
next uncached request for that note into a local hit. Check
`nostrmash_note_summary_guarded_admission_total` and the `note_summary` series
in `nostrmash_direct_lookup_outcomes_total`. An indexed counts lookup can
confirm that a recovered note is now local without starting another relay
lookup.

Use `NOSTRMASH_DEFERRED_NOTE_RECOVERY_ENABLED=false` to disable background
note retries while preserving foreground admission, profile persistence, and
guarded relay read-through. It defaults to `true`. For a recovery experiment,
compare matched windows with the same revision, relay settings and traffic mix.
Compare canonical insertions and subsequent local hits with primary admission
outcomes and continuous intake progress.

Use `nostrmash_lookup_admission_outcomes_total` with `workload` and `stage`
to distinguish API client pressure, Unix-socket server pressure, receipt quota,
canonical completion and provenance. `stage="receipt_response", result="ambiguous_transport"`
is a transport result and does not establish whether the write committed.
Use `nostrmash_lookup_admission_phase_seconds` with `workload` and `phase`
for lease, slot and rate waits and time inside the canonical transaction after
its connection was acquired. The existing continuous ingest phase histogram
still reports the aggregate hydration lane alongside the live lanes.

Set both mode values explicitly, keep the current reviewed source revision and
redeploy with Coolify. A Compose deployment can recreate containers and build
new image IDs when environment variables change. Check the deployment log,
then verify the running revision, role health, schema, socket bindings, receipt
lease and effective flags. Keep profile persistence, accepted canonical events
and pending derivation and search work intact. Check a local signed read and
the selected direct, thread and pagination behavior. Inventory the new IDs
after verification. This path also works after old controller images have been
cleaned up. Coolify's image rollback list has its own commit-tag eligibility
rules and uses the current runtime configuration. Verify availability in the
controller before using image rollback. [Coolify rollback behavior](https://coolify.io/docs/applications/deployments/rollbacks)

Image totals, writable layers, persistent volumes and build cache describe
different parts of Docker accounting. Shared image layers and build cache can
overlap. The inventory reports shared layer use without pricing those layers as
free space. Compare physical available bytes on the same verified mount before
and after an individual cleanup, and record concurrent database and WAL growth
when reporting reclaimed space.

### Fresh database bootstrap

The continuous observer supports a reviewed ceiling override via `--transition`.
Keep the original budget and pinned queue policy. The version 1 override binds
to the epoch, store identities, Meilisearch baseline and exact legacy limits
and commitments. It changes family, Meilisearch and combined ceilings only.
Run the same command with `--shadow` to compare both policies over four
observations without publishing a lease. Record the approved bytes, growth
samples, disk worksheet, rollback command and review date before enabling it.
Keep one publisher. Check explicit denial and fresh renewal when replacing
the service, then verify the ingestor consumes the lease. Restore the original
unit under hold if verification fails. Journal warnings report the existing
750 MB family crossing, 75% or estimated 48-hour remaining runway, and the
review deadline. Verify the operator alert route and set the review reminder
before switching. The review deadline never raises a ceiling.

#### Ordinary production resource policy

Run `observe-continuous-ingest.py <policy.json> <admission.json> --reader-gid <gid> --operating-policy`
for a deployment on ordinary resource accounting. The version-1 JSON contains
`epoch`, `mount_id`, `postgres_system_id`, `postgres_container`, `meili_path`,
`physical_reserve_bytes`, `durable_ceiling_bytes`, `other_reserved_bytes`,
`meili_drain_bytes`, and the 15 tracked `families`. Each family contains
`outstanding_and_peak_bytes` and may include `advisory_bytes`. Provide
`queue_budgets` or pin the full queue policy using `--queue-policy`. An
explicitly selected operating policy rejects transition settings. The lease
format, renewal cadence and resource identity checks are the same.

Account for live PostgreSQL and Meilisearch allocation once. The durable
ceiling includes outstanding ordinary family work and search drain. The
physical guard preserves its reserve and separately booked host work. Price
migrations, recovery and temporary work before reserving space. Capacity trend
and family thresholds are advisory. Actual allocation, WAL, scratch,
qualification and queue pressure can hold intake.

Save and verify the current unit, override, budget and timer inventory. Compare
the old and new decisions on identical read-only captures, install a single
publisher under explicit denial, and check a fresh operating report and lease
after restart. Retire the obsolete renewal and reversion units once these
checks pass. Retain the verified predecessor under private custody for an
explicit rollback. Connect `alert-operating-resources.py` to the existing
Alertmanager route and verify capacity and stale-lease reporting.

For an epoch-managed Coolify deployment, set the Compose location to `docker-compose.epoch.yml` after the reviewed bounded bootstrap. It combines `docker-compose.coolify.yml` and `docker-compose.continuous.yml` in a single parsed project. Persist `NOSTRMASH_DATASET_EPOCH`, the verified filesystem and PostgreSQL identities, the read-only observer directory, the approved live relays and registry seeds, and the post-reset `ANALYTICS_WEEKLY_COVERAGE_START`. The API and trust worker use the epoch as their Redis prefix. The overlay holds audience publication, qualification shadow, persistent fallback, backfill and contact-list crawling while keeping Compact PageRank, bounded analytics, search synchronization and registry processing enabled. Keep the existing protected configuration and dedicated service connections in the saved deployment settings. Check the rendered configuration and image revision, and confirm the observer can hold and resume intake, before restoring automatic deployments. [Coolify Compose deployment](https://coolify.io/docs/applications/builds/docker-compose)

The production epoch entrypoint uses `docker-compose.coolify-epoch-bind.yml` to pin the existing external Meilisearch volume and the existing read-only observer directory. Coolify 4.7.11 checks the unexpanded Compose source and rejects the portable overlay's parameter expressions in those storage fields. Compare the bindings with the running dedicated resources before saving the entrypoint. Other installations can use the portable `docker-compose.continuous.yml` overlay with their verified `NOSTRMASH_CONTINUOUS_CONTROL_DIR` and `NOSTRMASH_MEILI_VOLUME_NAME`.

Set `NOSTRMASH_EPOCH_OBSERVED_AUDIENCE_ENABLED=true` to serve observed follower counts and counts from locally indexed signed follow lists. Set `NOSTRMASH_EPOCH_QUALIFIED_AUDIENCE_ENABLED=true` to expose ready qualification generations through the same endpoint. Verify the publisher is pinned to the running release and has a fresh, reconciled generation before enabling this reader. The legacy qualification shadow stays disabled.

For a verified read-only fallback trial, set `NOSTRMASH_BOUNDED_RELAY_FALLBACK=true`. Lookup misses continue to use local data first and only the configured fallback relays for remote requests. The API defaults to two active lookups per instance and supports three, with up to three relays per lookup, 256 KiB frames and 1 MiB of received text per relay. Exact note and profile lookups can wait up to 175 ms for an active slot, with one waiting position per active slot. Fetched events and profiles are returned through the existing validation path. Plan a separate budget for persistent hydration before enabling its canonical and search writes.

For guarded dynamic live ingestion, `INGESTOR_DYNAMIC_RELAY_SLOTS` adds registry-selected sources to the configured baseline. Start with one slot and review queue age, retained and generated WAL, relay contribution and storage before moving to the second. Review the registry admission cap at the same time. The ingestor reads current registry eligibility and requires successful probe evidence within 30 minutes. It adds at most one dynamic source per reconciliation, drains displaced sources first and keeps the configured baseline on registry failure. Both sources use the same lease and write limits. The dialer resolves and validates a public address before TCP connection and verifies the relay hostname through TLS.

The guard caps the runtime at 20 sources in total and 15 registry-selected sources independently. A seven-relay configured floor leaves room for at most 13 registry-selected sources. Raise the configured slot allowance one step at a time after the two-slot rollout. Compare the next relay's first sightings, kinds and author coverage with secondary sightings, checkpoint freshness and the common lease utilization. Retain the current attempt and write limits during a coverage-only comparison.

`NOSTRMASH_REGISTRY_MAX_ACTIVE` controls the worker's eligible registry tier. Configured registry seeds without an operator pin count toward that tier. Use a tier wide enough to allow eligible alternatives beyond the live ingestor's configured baseline. The ingestor independently limits registry-selected connections through `INGESTOR_DYNAMIC_RELAY_SLOTS`.

The epoch-managed entrypoint requires `NOSTRMASH_MEILI_VOLUME_NAME`. Use the Docker volume name mounted at `/meili_data` on the serving Meilisearch container. Coolify's rendered name can differ from Compose's generated name. The volume is external so Compose requires the verified existing volume and cannot create an empty replacement.

Use `nostrmash_ingest_continuous_frames_total` to compare configured and registry frames reaching guarded admission, processor attempts and handled or failed attempts. Handled frames include duplicates and rejections. Compare with the processor outcome counters and first-sighting rows for accepted-event throughput and relay contribution. The frame counter starts at guarded admission, after the connector's frame filtering. `nostrmash_ingest_continuous_held` reports the latest lease and mount check. Compare `nostrmash_ingest_continuous_phase_seconds` across lease wait, write-slot wait, rate-token wait and processing. A frame holding a write slot can still be waiting for a rate token. Use both wait phases and processor latency before attributing slot wait to database contention. Use the histogram counts and frame counters to identify cancellations or lease rechecks.

Stage `NOSTRMASH_LIVE_WORKERS`, `INGESTOR_CONTINUOUS_ATTEMPTS_PER_SECOND` and `INGESTOR_CONTINUOUS_MAX_WRITES` independently. The defaults of one worker, five attempts per second and one write keep the starting configuration comparable to the prior production baseline. The candidate supports up to 20 attempts per second and four concurrent writes within the current guard. Compare useful commits, per-relay first and later sightings, queue age and search freshness before selecting a sustained setting. A missing or held lease pauses new dials and writes. Connected streams retain a small bounded buffer and may reconnect when a relay closes them. A failed write reconnects its relay from the durable checkpoint. Coverage resumes only after a new successful live boundary on a reconnected stream.

Use the epoch overlay's `NOSTRMASH_LIVE_AUTHOR_ANALYTICS_WORKERS` and
`NOSTRMASH_LIVE_PROFILE_STATS_WORKERS` to pace the two independently guarded
queues. The corresponding `*_BATCH_SIZE` overrides keep their ten-row defaults.
Change one measured bottleneck per stage and compare queue age, completed
repairs, lock contention, search synchronisation and database connections.

For the ordinary author-analytics queue, `cooldown_aware_resume` optionally
uses the measured work ready for another attempt when releasing a depth hold.
It uses the serving sweeper's five-minute claim lease and three-minute refresh
gap. Active claims and missing freshness still count. The raw high-water mark,
oldest age and independent search and foreground guards retain their limits.
Qualify the pinned queue policy against a matched read-only work sample before
turning on the option. A missing measurement holds intake.

For a standalone installation using the unguarded mode:

1. Deploy with `INGESTOR_TRUST_GATE_MODE=open`.
2. Snapshot starts as seeds only; trusted set grows as kind-3 contact lists ingest.
3. Flip to `trusted_only` only when `trusted_set_loaded=1` and size reflects your expected subgraph.
4. Enforce stops new untrusted kind-1 accumulation; it does not retroactively delete existing notes.

### Deprecated

- `TRUST_CANONICAL_INGEST_MODE` — deprecated, not wired. Use `INGESTOR_TRUST_GATE_MODE`.

## Open Ranking provider

The production Coolify Compose file enables the provider by default. Local Compose and standalone installations can opt in with `API_OPEN_RANKING_ENABLED=true`. Set `API_OPEN_RANKING_MAX_SCORE_AGE` based on the worker's publication cadence and recovery time after a failed run. The default is three hours for a worker scheduled hourly.

After the deployment webhook runs, check `/ready` and match the API build commit in `/metrics` to the merged commit. Confirm capability discovery, stats, and batch results through the public origin. From a separate browser origin, verify preflight and that JavaScript can read `Retry-After` and `X-Reason`. Use staging to compare maximum-size requests with the existing API latency and database-pool baseline before raising production limits.

After approval for optional profile search, enable `API_OPEN_RANKING_SEARCH_ENABLED` on the API. Confirm the capability document includes `/search/pubkeys`, then check an exact key, a lexical match and an empty result from the intended client. The route shares the native search request bucket. Monitor search DB and index latency, `429` and `503`, including when the search index is unavailable. Roll back by setting the search flag to false and refreshing the client capability cache. npub.world refreshes provider capabilities on a one-hour interval.

After approval for optional ranked followers, enable `API_OPEN_RANKING_FOLLOWERS_ENABLED` and confirm capability discovery. Check a small audience with total, a high-degree audience with a bounded exact result, and a request that returns unavailable when its exact answer exceeds the probe budget. Check `404` for an unknown key and `200` with total zero for a known key with no indexed followers. Restore the flag to false and refresh client capabilities on rollback.

Monitor latency and `429` and `503` responses for `/stats/pubkey` and `/rank/pubkeys` in the API metrics. The trust worker's `nostrmash_trust_active_snapshot_age_seconds` tracks time since its latest successful run. Open Ranking POST requests share a separate per-client bucket using `HTTP_BATCH_RATE_LIMIT_RPM`, with a burst capped at four requests.

To roll back, set `API_OPEN_RANKING_ENABLED=false` and redeploy the API. Confirm the well-known URL and both POST endpoints return `404`. See the [provider URL and usage examples](api.md#open-ranking-provider) for client integration.

## Relay intelligence

Role-aware recommendations are on by default after migration `000133_relay_role_intelligence.sql`. The design, including what is not verified, is [architecture/relay-intelligence.md](architecture/relay-intelligence.md).

- Apply `000133` before expecting role rows. Until then, new event projection no-ops and the API returns 503 `schema_not_ready`. `GET /api/v1/relays/popular` does not read the new tables.
- `RELAY_INTEL_ENABLED=false` returns 404 from the new routes and stops the worker loop. Existing rows stay.
- The worker rebuilds `relay_role_stats` about every 10 minutes and backfills stored events at 200 per 5 seconds. That backfill does not crawl relays. The statistics refresh stages live heads, then scans `relay_role_memberships` once. It does not read `relay_effective_memberships`.
- Tie repair runs once. After that pass completes it stays idle until `relay_intel_work_cursor` for `tie_repair` is set idle false with `next_run_at = now()`. Deletion discovery reads `relay_intel_deletion_notices` instead of joining the deletion ledger on every wake. After `cursor_tag = membership_v1`, projection reconcile visits only heads with `needs_replay` or `membership_count = -1`.
- Active probes are off by default. `RELAY_INTEL_ACTIVE_PROBES=true` and a dedicated `RELAY_INTEL_PROBE_SECRET_KEY` enable synthetic checks on up to 50 endpoints per role, ranked by current adoption. Set `RELAY_INTEL_GIFTWRAP_PROBES=true` to include DM privacy checks. Invalid probe settings disable publication while the API and ordinary worker jobs continue.
- `RELAY_INTEL_ALLOW_PRIVATE_NETWORK` is for a self-hosted deployment that must verify loopback or RFC1918 relays. Link-local and metadata hosts stay blocked. Leave it false on the public deployment.
- Rankings can be empty with `stats_not_ready` until the first successful aggregate refresh. That is not an outage of the popular-relays API. The statistics transaction has a two-minute per-statement timeout. Investigate refreshes above 60 seconds.
- Failed refreshes keep the last committed rankings and retry after a delay that doubles from 30 seconds to at most five minutes. Backfill continues between attempts. Check the snapshot age and `nostrmash_relay_intel_stats_refresh_failures_total` by phase. Worker logs include the consecutive failure count and next retry delay.
- Optimize and verify do not publish events. A single relay read-back is not global propagation. One API process runs at most `RELAY_INTEL_OPTIMIZE_CONCURRENCY` optimizations at once (default 4). The next request is HTTP 503 `overloaded` with `Retry-After: 1`. It is not queued, and it is not the per-client 429 `rate_limited` response. Configuration, diagnostics, recommendations, and cached rankings do not take that slot. `nostrmash_relay_intel_optimize_admission_total{result="rejected"}` counts those refusals. Benchmarks must not record them as completed optimizations.

### Upgrade through migration 000145

`000145_relay_intel_membership_and_retention.sql` adds membership integrity columns and four foreign-key indexes. If `000141_relay_intel_repair_lifecycle.sql` is pending, it also adds a lookup index on `replaceable_state`. `cmd/migrate` and boot-time migration apply every pending file inside one transaction. Build the indexes on existing populated tables concurrently before that transaction so the migration only checks the catalog. The migration sequence builds indexes on tables that it creates.

Do not edit `000144` or `000145` after either file has been applied. A checksum mismatch stops migration. Do not renumber them.

`IF NOT EXISTS` does not prove an index is valid or has the right definition. An invalid index left by a failed concurrent build occupies the name, is not used for cascades, and makes the migration skip the build.

#### 1. Pre-upgrade checks

Run these on the primary, in the application schema:

```sql
SELECT migration_id, checksum
FROM schema_migrations_audit
WHERE migration_id >= 'migrations/000133_'
  AND migration_id < 'migrations/000152_'
ORDER BY migration_id;

SELECT c.relname AS index_name, n.nspname AS table_schema, t.relname AS table_name,
       i.indisvalid, i.indisready, pg_get_indexdef(i.indexrelid) AS index_def
FROM pg_class c
JOIN pg_index i ON i.indexrelid = c.oid
JOIN pg_class t ON t.oid = i.indrelid
JOIN pg_namespace n ON n.oid = t.relnamespace
WHERE n.nspname = current_schema() AND c.relname IN (
    'idx_replaceable_state_kind_pubkey',
    'idx_relay_role_memberships_source_event',
    'idx_relay_config_heads_event_id',
    'idx_dm_relay_lists_latest_event_id',
    'idx_nutzap_info_latest_event_id'
);

SELECT c.relname, pg_size_pretty(pg_total_relation_size(c.oid)) AS total
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = current_schema() AND c.relname IN (
    'replaceable_state',
    'relay_role_memberships',
    'relay_config_heads',
    'dm_relay_lists_latest',
    'nutzap_info_latest',
    'events'
);
```

Confirm enough free disk and WAL space to build the indexes on all applicable tables. A concurrent index build writes the index and its WAL. Finish or roll back `idle in transaction` sessions before building; a concurrent build waits for snapshots those sessions still hold.

Expected definitions, all btree and with no predicate:

- `idx_replaceable_state_kind_pubkey` on `replaceable_state (kind, pubkey, d_tag)` when `000141` is pending
- `idx_relay_role_memberships_source_event` on `relay_role_memberships (source_event_id)`
- `idx_relay_config_heads_event_id` on `relay_config_heads (event_id)`
- `idx_dm_relay_lists_latest_event_id` on `dm_relay_lists_latest (event_id)`
- `idx_nutzap_info_latest_event_id` on `nutzap_info_latest (event_id)`

#### 2. Index preparation

For each missing index on an existing populated table, use the matching table and columns outside a transaction. For example:

```sql
SET statement_timeout = 0;
SET lock_timeout = 0;
CREATE INDEX CONCURRENTLY idx_relay_role_memberships_source_event
    ON relay_role_memberships (source_event_id);
```

Repeat for each applicable name and table. If upgrading from before `000133`, let the migrations create `relay_config_heads` and `relay_role_memberships` with their indexes. Watch `pg_stat_progress_create_index`. If a build is interrupted, the index remains invalid. Drop that name and build it again:

```sql
DROP INDEX CONCURRENTLY IF EXISTS idx_relay_role_memberships_source_event;
```

Verify each applicable prebuilt index is valid, ready, and exactly matches its expected definition before starting the transactional migration. Correct an invalid or mismatched prebuilt index concurrently before proceeding.

#### 3. Migration execution

Keep `MIGRATE_ON_BOOT=false` on API, worker, and ingestor so they do not open the migration transaction themselves.

Run the new `cmd/migrate` once. In Coolify, the one-shot `migrate` service runs it during deployment. Set `MIGRATE_PGOPTIONS` on that service through Compose interpolation, for example `-c lock_timeout=5s -c statement_timeout=120s` after the index preparation and rehearsal. Check any `options` in `DATABASE_URL`, which takes precedence over `PGOPTIONS`. The short lock timeout bounds how long DDL waits behind a writer. If a timeout fires, the migration transaction rolls back and the prebuilt indexes remain.

#### 4. Worker and API rollout

Stop the previous worker, then start the new one, after `000145` is in `schema_migrations_audit`. The new worker's projection writes `membership_count` and `membership_digest`. Starting it earlier fails those writes because the columns do not exist. The previous worker's inserts omit those columns, so Postgres stores `-1`. Leave that worker stopped once the new one is up. A head it inserted afterward would stay unknown until the next worker start, because a finished pass does not scan on every tick.

The API can roll out with the worker. Its optimization limit is process-local and does not depend on the new columns. Leave the old API up until the migration commits; an old API does not reference the new columns.

#### 5. Historical membership metadata

On startup the worker clears the reconcile idle flag. Heads with `membership_count = -1` are also eligible while that cursor is idle, so a finished `relay_intel_backfill_cursor` does not skip them. Reconciliation parses the authoritative event with the existing Go parser and rewrites the bounded membership set. It does not trust whatever rows are already stored.

A real empty or client-side-only list is stored as count 0. A truncated list keeps the bounded set and `truncated = true`. A deleted winner is not projected. An event that cannot be parsed is stored as `membership_count = -2` so it is not selected on every tick. `-2` is not a valid empty list.

The pass is one batch per backfill interval (default 200 rows every 5 seconds). A restart continues from `relay_intel_work_cursor` where `work_name = 'projection_reconcile'`.

#### 6. Post-upgrade checks

```sql
SELECT c.relname, i.indisvalid, pg_get_indexdef(i.indexrelid)
FROM pg_class c
JOIN pg_index i ON i.indexrelid = c.oid
WHERE c.relname IN (
    'idx_relay_role_memberships_source_event',
    'idx_relay_config_heads_event_id',
    'idx_dm_relay_lists_latest_event_id',
    'idx_nutzap_info_latest_event_id'
);

SELECT idle, cursor_tag, last_rows, last_completed_at
FROM relay_intel_work_cursor
WHERE work_name = 'projection_reconcile';

SELECT count(*) AS still_unknown
FROM replaceable_state rs
LEFT JOIN relay_config_heads h
  ON h.pubkey = rs.pubkey AND h.source_kind = rs.kind AND h.d_tag = rs.d_tag
WHERE rs.kind IN (3, 10002, 10006, 10007, 10012, 10013, 10050, 10051, 10063, 10102, 30002)
  AND (h.event_id IS NULL OR h.event_id <> rs.event_id OR h.needs_replay OR h.membership_count = -1);
```

`still_unknown` reaches 0 and `cursor_tag` becomes `membership_v1`. `nostrmash_relay_intel_membership_integrity_pending` is the same backlog. A selective lookup such as `EXPLAIN SELECT 1 FROM relay_role_memberships WHERE source_event_id = '<one event id>'` uses `idx_relay_role_memberships_source_event`.

#### 7. Monitoring

- `pg_stat_progress_create_index` during the concurrent builds.
- Replication lag and WAL volume while those builds run.
- `nostrmash_relay_intel_membership_integrity_pending` until it stays 0.
- `nostrmash_relay_intel_optimize_in_flight` and `nostrmash_relay_intel_optimize_admission_total`.
- Replaceable purge duration. The indexed cascade no longer sequential-scans these four child tables as account counts grow.

#### 8. Recovery and rollback

A failed concurrent build leaves an invalid index. Drop that index concurrently and build it again before migrating. Do not drop an index the migration has already accepted unless you are deliberately returning to the slow cascade.

If `cmd/migrate` rolls back, `000145` is not applied and the prebuilt indexes can stay. They match what the migration will create.

After `000145` commits, do not delete the migration row or edit the file. The previous binary can still run: new columns have defaults, and the replaced functions keep their old signatures. Stop the new worker before running that older binary for long, or it will keep writing the new columns. Dropping the columns is a forward fix, not a down migration.

Rolling back the API binary removes the optimization limit. It does not require a schema change.

### Upgrade through migration 000152

Canonical repair can delete a superseded profile projection. The search trigger then finds the latest remaining profile with the same normalized NIP-05 name. On an existing populated `profiles_latest`, prebuild migration `000152`'s lookup index outside a transaction.

Keep `SEARCH_VERIFIED_NIP05_ENABLED` false while upgrading the NIP-05 verification worker. Deploy and drain any older verifier instances before relying on fresh proofs. Enable exact precedence only after the eligible proof set has been refreshed under the fenced verifier or the operator has verified that older proofs cannot be selected. A bounded staging cohort should include duplicate claims, old proofs and accepted profile metadata awaiting projection. Compare degraded responses and profile-search latency against the existing API baseline. Set the option back to false to restore lexical search behavior without rolling back the proof write safeguard.

```sql
CREATE INDEX CONCURRENTLY idx_profiles_latest_nip05_normalized
    ON profiles_latest (lower(btrim(nip05)));
```

Check that the index is valid and ready on the application schema's `profiles_latest`. `pg_get_indexdef` should show a btree on `lower(btrim(nip05))`. Run `ANALYZE profiles_latest` to collect statistics for the index expression. Verify with `EXPLAIN` that the normalized-identity lookup can use the index. The one-shot migration will record `000152` with the prebuilt index in place.

## Contributor handoff checklist

Before merging/releasing behavior changes, contributors should provide operators with:

1. What changed operationally (routes, config defaults, queue/rebuild behavior, migration impact).
2. Which dashboards/metrics/endpoints should be watched first.
3. Rollback posture (binary-only or requires DB/operator action).

For this handoff, use:

- `migrations.md` for schema risk and rollback-aware guidance
- `compatibility.md` for external behavior/deprecation communication
- `../RELEASE.md` for release notes and rollback expectations

## Running the stack

For the first boot path, use [../README.md](../README.md). The standard containerized command is:

```bash
docker compose up --build
```

This starts:

- `postgres`
- `redis`
- `api` on `:8080`
- `ingestor`
- `worker`
- `trust_worker`

All services run embedded migrations on startup. That means schema mistakes show up immediately during boot, not later.

## Health and readiness

- `GET /health`: liveness only. The process is up.
- `GET /ready`: readiness check for API only. Returns `200` when Postgres is reachable and `503` otherwise.
- `GET /metrics`: Prometheus metrics on the API process.
- `GET /primal/ws`: Primal-compatible WebSocket upgrade endpoint for `REQ`/`CLOSE` traffic.

The ingestor, worker, and trust worker expose metrics on `METRICS_ADDR` when configured. API metrics stay on `HTTP_ADDR` at `GET /metrics`. Use [observability.md](observability.md) when you need the complete metric and tracing catalog rather than the operator-first subset below.

Compatibility gateway tuning:

- `PRIMAL_WS_MAX_SUBSCRIPTIONS` bounds active subscriptions per WebSocket connection.
- `PRIMAL_WS_REQUEST_TIMEOUT` bounds per-request filter processing.
- `PRIMAL_WS_MAX_MESSAGE_BYTES` caps inbound frame size.
- `PRIMAL_WS_MAX_REQ_PER_MINUTE` caps REQ frame rate per connection.
- `HTTP_DM_COMPAT_RATE_LIMIT_RPM` caps `get_directmsgs` compatibility requests per connection.
- `PRIMAL_WS_ALLOWED_ORIGINS` defines explicit browser-origin allowlist.
- `PRIMAL_WS_ALLOW_ANY_ORIGIN` disables origin enforcement when explicitly enabled.

HTTP edge protection tuning:

- `HTTP_RATE_LIMIT_RPM` default per-client rate for public HTTP APIs.
- `HTTP_RATE_LIMIT_BURST` token-bucket burst budget.
- `HTTP_SEARCH_RATE_LIMIT_RPM` tighter override for `/api/v1/search`.
- `HTTP_BATCH_RATE_LIMIT_RPM` tighter override for batch POST endpoints.
- Batch JSON bodies are capped at ~2 MiB and admin JSON bodies at 256 KiB; oversized requests return `413`.

Compatibility WS observability metrics:

- `nostrmash_primal_ws_connections`
- `nostrmash_primal_ws_frames_total{frame_type=...}`
- `nostrmash_primal_ws_requests_total{dialect=...,funcall=...,request_kind=...,outcome=...}`
- `nostrmash_primal_ws_request_duration_seconds{request_kind=...}`

HTTP API observability metrics:

- `nostrmash_api_requests_total{method,path_template,status_code}`
- `nostrmash_api_request_duration_seconds{method,path_template}`

Metrics use route templates (for example `/api/v1/events/{id}`) to avoid label-cardinality explosions; structured request logs still carry both actual and template paths.

Runtime/process and DB pool saturation metrics:

- Go runtime and process collectors are exported on each process metrics endpoint (for example `go_goroutines`, `go_gc_duration_seconds`, `process_cpu_seconds_total`, `process_resident_memory_bytes`).
- DB pool metrics are exported from API and worker processes:
  - `nostrmash_db_pool_open_connections`
  - `nostrmash_db_pool_in_use_connections`
  - `nostrmash_db_pool_idle_connections`
  - `nostrmash_db_pool_max_open_connections`
  - `nostrmash_db_pool_max_open_usage_ratio`
  - `nostrmash_db_pool_wait_count_total`
  - `nostrmash_db_pool_acquire_count_total`
  - `nostrmash_db_pool_acquire_duration_seconds_total`
  - `nostrmash_db_pool_canceled_acquire_count_total`
  - `nostrmash_db_pool_constructing_connections`
- Initial interpretation guidance:
  - A sustained `nostrmash_db_pool_max_open_usage_ratio` above `0.8` means the process is frequently near pool limit.
  - A rising `nostrmash_db_pool_wait_count_total` means callers are queueing for DB connections.
  - High `process_resident_memory_bytes` with increasing `go_goroutines` often indicates workload or leak pressure; correlate with request/job throughput before scaling.
  - Persistent non-zero `nostrmash_db_pool_constructing_connections` with rising waits can indicate churn under pressure.

Critical DB + queue/job latency/error metrics:

- DB operation latency and errors:
  - `nostrmash_db_operation_duration_seconds{operation,result}`
  - `nostrmash_db_operation_errors_total{operation}`
- Queue/job operation latency and errors:
  - `nostrmash_queue_operation_duration_seconds{operation,result}`
  - `nostrmash_queue_operation_errors_total{operation}`
- Worker execution latency:
  - `nostrmash_worker_job_execution_duration_seconds{job_type,outcome}`
- Practical interpretation:
  - If `nostrmash_db_operation_errors_total{operation="insert_canonical_event"}` rises, inspect canonical ingest writes and transaction failures first.
  - If thread-read operations (`get_event_replies`, `get_event_ancestors`, `get_event_raw_by_id`) slow down, inspect DB pool saturation and query/index health.
  - If `nostrmash_queue_operation_errors_total{operation="claim_available"|"complete_job"|"fail_job"}` rises, inspect queue table health, lock contention, and worker connectivity.
  - If worker outcomes in `nostrmash_worker_job_execution_duration_seconds` shift toward `retry`/`dead`, inspect derivation handler errors and queue failure transitions together.

Tracing signals:

- Core flows emit OpenTelemetry spans with `trace_id` correlation in logs.
- API accepts upstream trace context via `Traceparent` and returns `X-Trace-ID` on responses.
- Primary traced boundaries:
  - `http.request`
  - `query.*` orchestration spans
  - `store.*` data-access spans
  - `worker.queue.claim_available` and `worker.job.execute`
  - `ingest.live.handle_event` and `ingest.backfill.*`
- Initial interpretation:
  - If `http.request` is slow and child `store.*` spans dominate, prioritize DB and pool-path investigation.
  - If `worker.job.execute` is slow but store spans are short, prioritize derivation logic and downstream compute paths.
  - If `ingest.backfill.fetch_page` dominates, prioritize relay/network fetch behavior before DB tuning.

Failure taxonomy and panic recovery:

- Failure classes in logs:
  - `client_input`: bad request shape/parameters.
  - `dependency_transient`: timeout/cancel/unavailable dependency.
  - `storage`: Postgres/storage failures.
  - `queue_job`: queue claim/complete/fail and worker job lifecycle failures.
  - `internal_bug`: panic or unexpected internal fault.
- HTTP panic recovery:
  - Panics are recovered and returned as `500` `internal_error`.
  - Structured logs include `failure_class=internal_bug` and request/trace correlation fields.
- Worker panic recovery:
  - Job panics are recovered in worker execution loop.
  - Panicking jobs enter normal failure handling (retry/dead-letter) instead of silently killing worker goroutines.

First-class freshness/backlog/rebuild gauges:

- `nostrmash_ingest_checkpoint_freshness_seconds{mode,filter_group}`
- `nostrmash_worker_queue_backlog_oldest_pending_age_seconds`
- `nostrmash_rebuild_runs_active`
- `nostrmash_rebuild_active_oldest_age_seconds`

Storage/fallback operating gauges and counters:

- `nostrmash_storage_database_bytes`
- `nostrmash_storage_table_bytes{table}`
- `nostrmash_storage_table_rows{table}`
- `nostrmash_lookup_local_total{surface,result}`
- `nostrmash_lookup_fallback_total{entity,result}`
- `nostrmash_lookup_fallback_latency_seconds{entity}`

Fallback `result` is normalized to:

- `attempt`: fallback was attempted for the entity type
- `hit`: fallback recovered at least one requested missing entity
- `miss`: fallback completed but recovered none of the requested missing entities
- `error`: fallback infra/system failure; client-facing response may still degrade to not-found

Fallback labels are intentionally low-cardinality. Do not add relay URL, pubkey, event ID, identifier, or raw error string labels.
Use structured logs for incident details (`query_fallback_lookup_failed` with `entity_type`, `entity_key`/`entity_keys`, `error_class`, and `degraded_to_not_found`).

Storage/retention signal ownership:

- Storage gauges are emitted by the API process (`GET /metrics` on API).
- Retention purge counters (`nostrmash_retention_purge_runs_total`, `nostrmash_retention_purged_rows_total`) are emitted by the worker process (`METRICS_ADDR` when enabled). Targets include `jobs_terminal`, `invalid_events`, `invalid_events_payload`, `engagement_events`, `replaceable_events`, and `deletion_events`.
- Sustained growth slope matters more than one-off size steps after migrations/rebuilds.

Build/runtime identification:

- Each binary logs `build_info` at startup with:
  - `binary_role`
  - `version`
  - `commit`
  - `build_time`
  - `environment`
- The same identity is exposed in metrics via:
  - `nostrmash_build_info{binary_role,version,commit,build_time}`
  - `nostrmash_deployment_info{binary_role,service_name,environment}`

## Key operational concepts

### Relay state

Relay lifecycle and ingest progress are persisted, not held only in memory.

Useful views:

- `GET /api/v1/relays/health`
- `GET /admin/v1/relays`

`/admin/v1/relays` is anchored on durable `ingest_checkpoints` rows. Process memory may be fresher while a relay is actively connected, but persisted checkpoints are the last-known operational truth that survives restarts.

Checkpoint rows currently carry:

- relay identity and scope: `relay_url`, `mode`, `filter_group`
- ingest range markers: `since`, optional `until`, optional `cursor`
- lifecycle status: `status`
- liveness metadata: `updated_at`, optional `eose_seen_at`

After restart, missing live connections do not imply there is no state. Treat rows as stale-but-useful last-known operational truth until new updates arrive.

### Checkpoints

`ingest_checkpoints` are the durable record of where live or backfill ingest last got to for a relay/filter group.

Checkpoint semantics:

- `since` and optional `until` bound the relay history scope
- `cursor` is an optional relay-specific resume marker when backfill needs one
- `updated_at` is the last durable write to the checkpoint row
- `eose_seen_at` records when a relay signaled end-of-stored-events

Statuses in current code:

- `running`
- `completed`
- `failed`
- `paused` exists in the model but is not actively driven by the current ingestor flow

Backfill completion is based on relay EOSE or repeated empty pages when EOSE is not sent.

### Jobs

Jobs live in Postgres and move through:

- `pending`
- `running`
- `succeeded`
- `dead`

The worker claims jobs with `FOR UPDATE SKIP LOCKED`, pushes claimed work to a bounded in-process worker pool, retries failures, and dead-letters after the configured max attempts.
Stale running-job recovery is worker-pool scoped: `worker` only recovers `jobs.worker_pool='default'` and `trust_worker` only recovers `jobs.worker_pool='trust'`.

Worker throughput tuning:

- `WORKER_CONCURRENCY` controls bounded in-process worker pool size (default `4`).
- `WORKER_JOB_RETENTION_ENABLED` enables periodic cleanup of old terminal jobs (default `true`).
- `WORKER_JOB_RETENTION_SUCCEEDED_MAX_AGE` and `WORKER_JOB_RETENTION_DEAD_MAX_AGE` control retention windows.
- `WORKER_JOB_RETENTION_RUN_INTERVAL` and `WORKER_JOB_RETENTION_DELETE_BATCH_LIMIT` bound cleanup cadence and delete volume.
- `WORKER_INVALID_EVENTS_RETENTION_ENABLED` enables periodic cleanup of old `invalid_events` rows (default `true`).
- `WORKER_INVALID_EVENTS_RETENTION_MAX_AGE`, `WORKER_INVALID_EVENTS_RETENTION_RUN_INTERVAL`, and `WORKER_INVALID_EVENTS_RETENTION_DELETE_BATCH_LIMIT` bound invalid-event retention behavior.
- `WORKER_INVALID_EVENTS_PAYLOAD_TRIM_ENABLED` enables optional payload-only trimming (`raw_payload -> NULL`) before full-row retention.
- `WORKER_INVALID_EVENTS_PAYLOAD_TRIM_MAX_AGE` and `WORKER_INVALID_EVENTS_PAYLOAD_TRIM_BATCH_LIMIT` bound payload trimming when enabled.
- `WORKER_RETENTION_ENGAGEMENT_ENABLED` enables periodic purge of raw engagement events (kinds `6`/`7`/`9735`; default `true`).
- `WORKER_RETENTION_ENGAGEMENT_MAX_AGE` (default `768h`/32d), `WORKER_RETENTION_ENGAGEMENT_DEAD_GRACE` (default `168h`/7d), `WORKER_RETENTION_ENGAGEMENT_RUN_INTERVAL`, and `WORKER_RETENTION_ENGAGEMENT_DELETE_BATCH_LIMIT` bound engagement retention. Lifetime `reaction_counts`/`repost_counts` survive; derivation-safe guard blocks in-flight jobs.
- `WORKER_RETENTION_REPLACEABLE_ENABLED` enables periodic purge of superseded raw replaceable events (kinds `0`/`3`/`10000`/`10001`/`10002`/`10003` and parameterized `30000`/`30023`/`30311`/`34235`/`34236`; default `true`). Only versions strictly older than the current winner are removed.
- `WORKER_RETENTION_REPLACEABLE_MIN_AGE` (default `24h`, by `first_seen_at`), `WORKER_RETENTION_REPLACEABLE_DEAD_GRACE` (default `168h`/7d), `WORKER_RETENTION_REPLACEABLE_RUN_INTERVAL`, and `WORKER_RETENTION_REPLACEABLE_DELETE_BATCH_LIMIT` bound replaceable retention. The latest-version projections (`contact_lists_latest`, `relay_lists_latest`, `profiles_latest`, `replaceable_state`) survive; derivation-safe guard blocks in-flight jobs.
- `WORKER_RETENTION_DELETION_ENABLED` enables periodic purge of processed raw deletion events (kind `5`; default `true`). The `deletion_events` tombstone ledger survives (migration `000050` dropped the `events` FK cascade).
- `WORKER_RETENTION_DELETION_MAX_AGE` (default `336h`/14d), `WORKER_RETENTION_DELETION_DEAD_GRACE` (default `168h`/7d), `WORKER_RETENTION_DELETION_RUN_INTERVAL`, and `WORKER_RETENTION_DELETION_DELETE_BATCH_LIMIT` bound deletion retention. Derivation-safe guard blocks raw events whose `derive_event_bundle` job is still in-flight, so a tombstone is always projected before its raw event is purged.

Primary inspection endpoint:

- `GET /admin/v1/jobs`

### Rebuilds

Projection rebuilds are first-class operational actions, not ad hoc scripts.

Useful endpoints:

- `GET /admin/v1/rebuilds`
- `POST /admin/v1/rebuilds`
- `GET /admin/v1/derivation-versions`

Full rebuilds are the version-promotion path. Narrow rebuild scopes exist for single-event, pubkey, and time-range repair.

Discovery projection rebuild order (when recovering discovery surfaces end-to-end):

1. `event_hashtags`
2. `note_discovery_stats`
3. `follower_edges` (recomputed from canonical kind `3` events via contact-list derivation)
4. `profile_public_stats`
5. `profile_discovery_stats`

Notes:

- The order keeps dependency ownership explicit (`profile_*` depends on lower-layer interaction/follow projections).
- Rebuilds consume canonical Postgres data and do not require live relay access.
- Truncating these derived tables is safe if you rerun the sequence above.

Ecosystem tables that only fill as new events arrive can be backfilled with a full rebuild. Each one walks stored events in cursor batches. The claim ledger keeps a second run from double-counting daily counters. `zap_receipts` only sees receipts that have not been purged yet.

```json
{"derivation_name":"event_attributes","target_version":1,"scope":{"type":"full"}}
{"derivation_name":"profile_fields","target_version":1,"scope":{"type":"full"}}
{"derivation_name":"author_recent_events","target_version":1,"scope":{"type":"full"}}
{"derivation_name":"zap_receipts","target_version":3,"scope":{"type":"full"}}
```

POST each body to `/admin/v1/rebuilds`. `author_recent_events` also writes `author_first_seen`.

Author analytics projection rebuild order:

1. `author_activity_daily`
2. `author_engagement_stats`
3. `author_topic_stats`
4. `author_media_mix_stats`
5. `author_activity_windows`
6. `author_posting_patterns`

Conversation projection rebuild order:

1. `thread_projection`
2. `thread_summary`

Trust-aware discovery projection rebuild order:

1. `trusted_note_discovery_candidates`
2. `trusted_profile_discovery_candidates`

Additional notes:

- Analytics and conversation rebuilds depend on canonical `events` plus lower-layer interpreted relationships (`event_references`, `thread_edges`, reactions/reposts/zaps).
- Trust-aware discovery rebuilds depend on canonical discovery projections plus the latest trust snapshot tables (`trust_graph_snapshot`, `trust_scores_global`).
- None of the projection rebuild paths require relay I/O at rebuild time; relay access is ingest-only.

### Trust runs

Trust computation is run by `trust_worker` and publishes durable global trust output into Postgres.

Useful endpoints:

- `POST /admin/v1/trust/runs` to trigger a run
- `GET /admin/v1/trust/runs` and `GET /admin/v1/trust/runs/{runID}` for run status
- `GET /admin/v1/trust/scores` and `GET /api/v1/trust/scores` for score visibility
- `GET /admin/v1/relays/suggestions` for operator-facing trust-weighted relay recommendations

Run `GET /admin/v1/trust/interaction-rank-comparison` against a small isolated dataset. One comparison can run per PostgreSQL database at a time, with a three-second deadline. A read admits up to 10,000 combined follower and stored interaction rows. With `refresh=true`, the existing interaction projection must independently fit 10,000 rows, and follower plus raw interaction input rows must fit 10,000 combined. The API checks these limits before loading the graph or changing weights. A comparison above budget returns `503` and leaves the existing projection intact. Use offline ranking benchmarks for a large graph.

Trust execution phases:

- `trust_sync_graph_redis`: materialize run-scoped graph snapshot keys in Redis from `follower_edges` and active `trust_seeds`
- `trust_compute_global_scores`: run deterministic iterative graph ranking and stage rows for promotion
- `trust_promote_run`: atomically publish staged rows into `trust_scores_global`, clear that run's `trust_scores_global_stage` rows, and mark the run succeeded

If `trust_graph_snapshot_refresh_failed` mentions `trusted_profile_discovery_candidates_pubkey_fkey` / `23503`, deploy migration `000051` (drops parent FKs on trusted discovery candidate tables; soft cleanup remains). Until then the refresh aborts and rolls back.

If `trust_scores_global_stage` is multi-GB with tens of millions of rows, older runs accumulated stage data before promote cleanup existed. Reclaim when no trust promote is in flight:

```sql
-- Safe when no trust run is mid-compute/promote.
TRUNCATE trust_scores_global_stage;
```

After failed/rolled-back discovery refreshes, candidate tables can also bloat with dead tuples (`trusted_note_discovery_candidates` especially). After the FK fix is live and refreshes succeed again, run `VACUUM (VERBOSE) trusted_note_discovery_candidates;` and `VACUUM (VERBOSE) trusted_profile_discovery_candidates;` (or `VACUUM FULL` during a maintenance window for full reclaim).

Operational run metadata:

- `trust_runs.redis_snapshot_ref` links a durable run to the Redis snapshot used for compute
- `trust_runs.last_error` captures terminal failure context when phase execution fails
- `trust_runs.input_follower_edges_count` and `trust_runs.score_rows_published` expose run cardinality
- `trust_runs.current_phase`, `phase_started_at`, `phase_finished_at`, and `phase_last_error` capture phase state
- `trust_runs.sync_job_id`, `compute_job_id`, and `promote_job_id` identify per-phase queue jobs

Trust metrics:

- `nostrmash_trust_queue_backlog_oldest_pending_age_seconds`
- `nostrmash_trust_runs_active`
- `nostrmash_trust_active_oldest_run_age_seconds`
- `nostrmash_trust_active_snapshot_age_seconds`
- `nostrmash_trust_score_rows_published_total`
- `nostrmash_trust_phase_duration_seconds{phase,outcome}`
- `nostrmash_trust_compute_stage_duration_seconds{stage,outcome}` covers graph loading, adjacency and weight preparation, ranking iterations, ordering, staging, publication and post-publication recount. Read from the trust worker scrape. Some stages include substages.
- `nostrmash_trust_compute_stage_heap_bytes{stage}` samples process-wide allocated Go heap objects at stage completion. Pair it with process RSS, GC series, cgroup memory peak and pressure events. A sampled end-of-stage value cannot establish peak headroom.
- `nostrmash_trust_rank_iterations{implementation}` and `nostrmash_trust_rank_residual{implementation}` describe convergence for the last nonempty successful computation, independently of publication.

For an approved capacity canary, set `TRUST_ENABLE_COMPACT_RANKING=true` on a PostgreSQL follow-only trust worker. Compare stage times, worker peak RSS, cgroup pressure, iteration residual, published score order and snapshot age against a matched reference run. Redis snapshots and interaction graphs use the existing weighted implementation. On parity, pressure or freshness failure, stop expansion and restore the flag to false before retrying. Both paths use the same staged transaction and last published scores.

Run `python3 scripts/ops/compact-ranking-reference.py --hours 18` from an authorized environment with access to the local Prometheus endpoint. Each sample requires single-execution histogram deltas from one deployed commit and process, plus one successful recount in the promote scrape. A continuously observed process can supply the first successful histogram observation. A missing process sample, worker replacement, or absent recount scrape excludes the execution. The output includes the process start with each sample. Use the resulting per-build sample counts when collecting seven comparable reference executions. Separate periods when the workload or ranking configuration changed.

Use `scripts/ops/compact-ranking-cycles.sql` to capture the latest seven cycle records before job retention removes their timing evidence. The queue-inclusive intervals include scheduling delays and are separate from stage execution. The stored trust-run finish can precede both the publication transaction commit and the subsequent follower recount. A successful promote job can also carry a failed recount. Confirm the stage success outcome separately. Save build identity, effective graph inputs, workload and cgroup counters with each set. Compare four consecutive successful scheduled compact cycles, including a representative restart and maintenance overlap, against the comparable reference series. Require peak container memory below 4.5 GiB, zero new max-memory or OOM events, successful publication, ranking parity, at least a 20% lower median compute-through-recount duration and stable derivation and API metrics. Restore `TRUST_ENABLE_COMPACT_RANKING=false` on a mandatory failure and verify the next complete reference publication. Preserve the last complete published scores during rollback.


Trust incidents and recovery:

- If trust jobs are not running, check `jobs.worker_pool='trust'` queue backlog and `trust_worker` process health.
- If a run fails, inspect `trust_runs.last_error`, then retrigger with `POST /admin/v1/trust/runs` once corrected.
- Redis state is disposable working state. If Redis is lost/corrupted, trigger a fresh trust run to rehydrate and republish from Postgres.

Trust-driven ingest prioritization:

- Relay ordering is currently calculated at ingestor startup from `trust_scores_global` + `relay_lists_latest`.
- Use `INGESTOR_TRUST_PRIORITIZATION_ENABLED` and `INGESTOR_TRUST_PRIORITIZATION_TOP_PUBKEYS` to control trust ordering behavior.
- If trust prioritization is disabled or fails, ingest falls back to configured relay order.
- Trust-targeted pubkey fetch is on by default (`INGESTOR_TRUST_FETCH_ENABLED`). Each selected author is requested in separate REQs: recent notes and long-form (kinds `1`, `30023`), replaceables (kinds `0`, `3`, `10002`), media and live activities (kinds `20`, `21`, `22`, `34235`, `34236`, `30311`), and lists (kinds `10000`, `10001`, `10003`, `30000`). The note request is also sent to up to three of that author's write relays when they are not already in the ingest set. Write relays come from the newest kind-10002 `r` tags (marker missing or `write`), or from the legacy kind-3 content relay map when the author has no relay list. A write relay is dialed only after the registry's latest probe reached EOSE, and only when it is not blocked, drained, or listed in `INGESTOR_RELAY_DISABLED`. The profile fallback uses the same extra relays when it looks up that author's notes. Accounts with at least 1000 followers are included in `trust_graph_snapshot` at hop 1 and fetched ahead of ordinary trust ranks, so a note the live firehose missed is filled in without replaying the whole relay stream. Set `INGESTOR_TRUST_FETCH_ENABLED=false` to turn the backfill off.
- Frontier behavior is bounded and smoothed by `INGESTOR_TRUST_FETCH_MAX_TRACKED_PUBKEYS`, `INGESTOR_TRUST_FETCH_MAX_SELECTED_PER_CYCLE`, `INGESTOR_TRUST_FETCH_REFRESH_INTERVAL`, `INGESTOR_TRUST_FETCH_STABLE_WINDOW`, and `INGESTOR_TRUST_FETCH_MAX_PROMOTIONS_PER_CYCLE`.
- Retry and fetch pacing are controlled by `INGESTOR_TRUST_FETCH_COOLDOWN` and `INGESTOR_TRUST_FETCH_RETRY_DELAY`; recent lookback is bounded by `INGESTOR_TRUST_FETCH_RECENT_LOOKBACK_SECONDS`.

Trust-bounded ingest gate (storage bounding):

- `INGESTOR_TRUST_GATE_MODE`: `open` (shadow, default) or `trusted_only` (enforce author trust for kind-1 roots and kinds 4/5/20/21/22/1984/9802/10000/10001/10003/30000/30023/30311/34235/34236; kind-1 replies and kind 1111 use a stored root, otherwise author trust; kinds 6/7/16/9735 use target-exists).
- `INGESTOR_TRUST_GATE_MAX_HOPS` (default `2`) and `INGESTOR_TRUST_GATE_REFRESH_INTERVAL` (default `2m`) control the in-memory trusted set loaded from `trust_graph_snapshot`.
- Prerequisites on `trust_worker`: `TRUST_SEED_PUBKEYS`, `TRUST_GRAPH_SNAPSHOT_REFRESH_INTERVAL`, `TRUST_RUN_INTERVAL`. The global scheduler uses the last recorded run creation to preserve the cadence across restarts. An overdue interval gets one scheduled attempt once the worker is up. Pending or running jobs keep the next scheduled attempt waiting.
- Rollout guide: [Trust-bounded ingest rollout](#trust-bounded-ingest-rollout).

Trust fetch and suggestion metrics:

- `nostrmash_trust_fetch_frontier_count{state}`
- `nostrmash_trust_fetch_cycles_total{outcome}`
- `nostrmash_trust_fetch_pubkeys_total{outcome}`
- `nostrmash_trust_fetch_pubkeys_selected_total`

### Contact list crawl

Follower counts reflect locally stored kind-3 contact lists. The finite recovery writer in this candidate handles first local imports from the existing queue. It requires a coordinated ingestor and backfill-worker upgrade, schema 170 or later with observation-integrity migration 168 applied, an explicit allowlist, a process-bound permit and healthy pressure telemetry. Use the same reviewed build for both services. The application and Coolify Compose defaults are disabled. Keep the explicit production override disabled pending pilot approval. A runtime without an admission handler reports `durable_admission_unavailable` before claiming work or contacting relays.

Inspect `nostrmash_contact_list_crawl_config{job="nostrmash-ingestor",setting="enabled"}` and the ingestor loop's `nostrmash_contact_list_crawl_running`. The latter is 1 once a valid pilot has dispatched a cycle with a live lease and current pressure telemetry. The last-cycle gauge is a loop heartbeat. Last-recorded-check measures a persisted result. Combine ingestor and backfill-worker samples for completed misses and committed first imports. The zero startup timestamp means no observation since the process started.

The operator owns the expected state in [monitoring inventory](../observability/recording_rules/contact_crawl_expectation.yml), independently of the ingestor's current effective state. Keep expectation off until the activation gate is approved. For an intentional pause leave expectation on, record the owner, reason and expiry in the deployment change record, and set the approved Unix expiry in the inventory. Clear the pause timestamp after resuming. Scrape loss, absent loop telemetry and disabled crawling alert after five minutes when enabled operation is expected. An expired pause alerts separately. Review the current resource envelope and failure before authorizing a restart. The alert never enables crawling.

For a bounded local evidence snapshot, use `psql -X -v ON_ERROR_STOP=1 -v target=PUBLIC_HEX_KEY -f scripts/ops/social-graph-diagnostics.sql` in the authorized DB session. The queue result is the oldest 1,000 due rows across hops. The target read checks up to 1,001 indexed edges including the over-budget sentinel. The script emits aggregate counts and provenance mismatches and has short read-only transaction timeouts. Record the deployment SHA with results. For an over-budget target, use the bounded comparison method in the [execution plan](design/social-graph-integrity.md#reproducing-the-diagnostics).

The first-import pilot claims already queued authors and fetches only kind 3. It skips resident-queue seeding, refresh, frontier expansion and metadata fetches. The generic scheduler retains its rotating lanes, bounded expansion checkpoints and capacity controls for separately approved work.

- Prefer allowlisted write relays, then allowlisted fallback ingestion relays. Ignore disabled routes. Group up to 32 claimed authors by relay, with up to eight independent author filters per subscription, four routes per author, three concurrent relay groups and one request per relay at a time. A connection is capped at 3 MiB read and 64 KiB written, including TLS, HTTP upgrade and WebSocket control traffic.
- Require complete usable EOSE on all selected routes before staging a new first import. Check signatures and reconcile by newest timestamp then lowest event ID. A bounded miss preserves locally accepted data. Jittered retry preserves prior certified coverage evidence.
- Stage one signed event at a time through the ordinary backfill job queue. The transactional unique slot survives ingestor and worker restarts. One attempt is reserved up front. A dead reservation stops further work under that process grant. After reviewing the failure, an operator can authorize a replacement process with a fresh grant. Releasing a terminal slot discards the duplicate signed payload and preserves the job result for standard retention. A second process may have a separate finite grant only with explicit operator authorization. Concurrent processes still share the database's single admission slot.
- The worker fences its exact job claim and the crawl author's claim. It takes the author-coordinate lock and rechecks accepted kind-3 history, projections, outgoing edges, relay-role projections, spam and tombstones. A known predecessor, including an unprojected live event, defers the crawl candidate. Canonical event, relay provenance, standard projections, any needed counter/discovery rebuilds and freshness update commit together. There is no separate accepted-but-underived crawl bundle.
- The import envelope permits at most 24 KiB of signed event JSON, 256 total tag elements, 64 distinct valid follow targets and zero unresolved-reference repair jobs per attempt. Existing graph writer locks cover up to 65 profile targets for the whole transaction. Sentinel probes cap synchronous profile rebuild inputs at 256 rows per target and 2,048 in total, including the staged graph rows. Recheck around each rebuild. Prefer an existing current-version public counter baseline when the known graph invariants hold and no repair or active claim is pending. Apply the history limits only to profiles requiring a rebuild. The ordinary incremental delta path updates its counters without rebuilding history. The import leaves independently queued work and last-computed discovery and analytics snapshots intact. Existing event-driven updates and periodic discovery rescoring retain their normal thresholds. The import does not schedule an unbudgeted historical rebuild. Defer an over-limit profile with a missing or inconsistent baseline, and defer a missing baseline with prior authored history to ordinary ingestion. Concurrent live history can change between READ COMMITTED statements. Statement, lock and transaction deadlines remain part of the envelope. Ordinary live admission and derivation retain their existing rules.
- A staged job may drain for at most 15 seconds from staging, bounded earlier by the reservation deadline. The ingestor stops new work on a pressure event. A canceled or stale worker cannot leave a partial canonical write. An expired stage becomes a terminal no-op on claim if the backfill worker was unavailable. The durable slot holds new stages while an older job is outstanding.

A first local observation updates the contact graph without creating follower growth or notifications. A forward replacement of a previously known undeleted list records observed additions and removals, including changes from a valid empty list. The list timestamps bound the observation interval. The event does not encode the instant each relationship changed. Gains carry the winning event ID for notification deduplication, and notifications for new-format gains have a seven-day publication-age limit. Existing history retains its original semantics.

For follower-counter integrity, run `scripts/ops/follower-stats-repair.sql`
in psql with `-v after=<last-returned-key>`. It takes one read-only page of
up to 25 targets from the existing edge and stats indexes. It caps incoming
and outgoing count probes separately at 10,001 rows and reports exhausted
probes without returning a count. The check compares observed totals and
the invariant that trusted totals cannot exceed observed totals. The query
covers incoming-only targets without a stats header and does not depend on
authored-note volume.

Resume at `next_after` only after a successful transaction. A blank cursor
means the window is exhausted. For an approved bounded repair, supply
`-v enqueue=true` to queue only the confirmed mismatches in that page under
the same timeouts. The existing sweeper recomputes absolute counts from
current inputs. Monitor pending age, actionable mismatch count and worker
errors between pages. Stop dispatching pages on a resource gate breach.
Treat large-degree `budget_exceeded` targets separately using a bounded
offline or operator-approved plan. This tool performs no edge rebuild and
does not reconstruct historical transitions.

A finite permit and an explicit `INGESTOR_CONTACT_CRAWL_RELAY_ALLOWLIST` are mandatory whenever crawling is enabled. Both relay hints and fallback routes must be in that allowlist. Provide a regular JSON file as `INGESTOR_CONTACT_CRAWL_PILOT_FILE`. Mount the operator-managed directory read-only into the ingestor and update the file via atomic replacement. Production activation requires measured resource limits and a successful release preflight under the gates in the [execution plan](design/social-graph-integrity.md#execution-ledger-and-dependency-gates). Set `mode` to `first_import_v2`. Set the grant's `lease.process` to the process logged as waiting for a pilot lease. Set `author` to the explicitly selected due queue key as 64 lowercase hex characters. For the initial proof, verify that the author has never been attempted. The claim cannot select a substitute or retry automatically. A separately authorized future grant may explicitly select a previously deferred author once due. Set batch size and maximum relays per author both to one. Set `lease.expires_at` within five minutes and `lease.maximum` with integer `authors`, `requests`, `bytes`, `edges`, `first_import_attempts` and `wal_bytes` for the whole grant. The proof reserves exactly one author, one relay request, one import attempt and the existing worst-case wire and edge ceilings. Set the approved `max_wal_bytes_per_attempt` equal to the total WAL allowance. Charge that envelope, one import attempt and 64 potential edge inserts for each author dispatched. Failed and rolled-back attempts retain their full charge. Include `relays` with the exact canonicalized relay URLs from the effective allowlist in sorted order and `max_requests_per_relay` equal to one. A changed permit or relay list stops the active lease. Cooldown honors relay throttling and the bounded Retry-After response. Use `scripts/ops/crawl-pilot-observer.py` with these same fields and the approved pressure checks. Its heartbeat carries the permit mode, author, relay and budgets and expires within 45 seconds. Use `--once` for the one-request proof. Use UTC RFC 3339 timestamps. The ingestor reserves at the start of each cycle and debits worst-case work even after partial completion or cancellation. From the first reservation, the ingestor polls every five seconds, including between cycles. A missing, stale or unsafe heartbeat or a depleted lease stops further work and cancels in-flight requests. It does not roll back events already committed. Reauthorize only after operator review and a new process-bound grant. This setting does not enable crawling by itself.

Use `docker-compose.crawl-pilot.yml` as an explicit override of an isolated or otherwise approved deployment. The ingestor reads `/run/nostrmash/contact-crawl/permit.json` through a read-only directory bind. Give `NOSTRMASH_CRAWL_PILOT_CONTROL_DIR` a pre-created, dedicated host directory owned by the observer, with group traversal for `NOSTRMASH_CRAWL_PILOT_READER_GID`. The latter adds a supplemental reader group to the unprivileged ingestor. Run the observer with `--reader-gid "$NOSTRMASH_CRAWL_PILOT_READER_GID"`, using a host account allowed to set that group. The observer publishes 0640 files by replacing the inode in the mounted directory. The base Compose and overlay do not activate the crawler. The hosted operator fixture checks that the same running unprivileged container sees the replacement and cannot write through the bind.

The worker checks the cluster WAL insert position from the start of staging, before canonical writes and again before commit. It also measures the interval after a commit or abort. A failed stage or observed overrun stops further work under the process grant. These deltas count other writers. The brake runs between SQL operations, so an individual statement can exceed the remaining allowance before the worker can detect it. Production rollout requires separate measured database headroom and the pressure observer. Use isolated PostgreSQL runs to size per-attempt WAL, lock time, profile rebuild cost and drain across observed hub distributions. Confirm the operator-managed observer and permit together at the intended pace before approval. The limits above are implementation bounds. Approved disk, WAL and load limits require measured values. Report `admission_projected`, `admission_deferred`, `admission_failed`, `admission_expired`, `admission_queued` and `admission_not_queued` separately. Use completed imports rather than queued jobs or reserved authors to estimate useful throughput.

With `TEST_DATABASE_URL` pointed at an idle disposable PostgreSQL 18 instance, measure the signed-event lifecycle with:

```sh
go test ./internal/worker/runtime -run '^$' -bench '^BenchmarkContactCrawlFirstImport$' -benchtime=4x
```

The benchmark uses a disposable schema and reports elapsed time and total WAL interval bytes per attempt for 1 and 64 targets. Other connections can generate WAL in the same interval. Keep the instance idle for attribution. Repeat with representative high-degree and mixed workloads before sizing a production permit.

The established-profile fixture includes 10,000 authored events, targets with 10,000 and 42,000 incoming edges, and a new target. It measures transaction abort and terminal settlement, checks that the original grant stays stopped, then measures a successful retry under a fresh grant. Run it on an idle disposable PostgreSQL cluster using:

```sh
go test ./internal/worker/runtime -run 'TestContactCrawlImportCommitsOnlyBoundedFirstLists/large_histories' -count=5 -v
```

On local PostgreSQL 18.7, median abort and failure settlement took 35.27 ms and generated 27,032 bytes of cluster WAL. Median retry and successful settlement took 19.72 ms and generated 22,976 bytes. The abort trials ranged from 26,912 to 758,416 cluster WAL bytes. These measurements are isolated fixture observations. The upper observation shows why a figure for successful writes alone cannot set a production budget.

Start isolated verification with `INGESTOR_CONTACT_CRAWL_BATCH_SIZE=1` to validate the single-slot admission path. Broader relay traffic, general replacements, neighbor expansion and automated steady state require distinct authorization. Roll back by removing the healthy heartbeat or disabling the ingestor crawler, allow reserved work to expire or finish, then verify the slot is terminal and no freshness update was recorded for rolled-back jobs. Preserve accepted canonical events.

Metrics:

- `nostrmash_contact_list_crawl_due_sample{hop}` (oldest 1,024 due rows)
- `nostrmash_contact_list_crawl_cycles_total{outcome}`
- `nostrmash_contact_list_crawl_pubkeys_total{outcome}`
- `nostrmash_contact_list_crawl_tags_enqueued_total`
- `nostrmash_ingestor_background_loop_panics_total{loop}` counts a recovered panic in the crawl or any other ingestor background loop. Live relay subscriptions stay up; the named loop stops until the process restarts.

#### Crawl pilot disk and WAL estimate

Run `python3 scripts/ops/crawl-pilot-budget.py reviewed-baseline.json` with
current measurements from the shared mount and matched workload windows. Use
decimal bytes for all byte fields. The calculator reports the disk deductions
in `disk_holds_bytes`, remaining space for permanent growth in
`available_growth_bytes`, and any shortfall in `disk_shortfall_bytes`.

- Reserve the greater of 100 GB and the measured recovery and rollback floor.
  Project unrelated shared growth over at least seven days.
- Enter peak additional WAL that remains on the mount in
  `additional_retained_wal_peak_bytes`. Also account for generated WAL in the
  hourly and daily throughput limits. Include concurrent maintenance WAL in
  their background deductions when the measurements omit that maintenance.
- Enter the maximum simultaneous extra filesystem occupancy of planned
  reindexing, rewrites, shadow objects, and sort scratch in
  `additional_temporary_maintenance_peak_bytes`. Include copies that coexist
  through the swap and any space needed until abort or rollback completes.
  Existing baseline files are already reflected in available disk. Reserve
  space for overlapping maintenance together and use the largest peak among
  operations whose schedules enforce separation. Older input files default
  to zero and represent a pilot with no concurrent maintenance reservation.
- Reserve the remaining cost of draining in-flight work in
  `inflight_drain_bytes`. Assign each increment to one disk deduction.
  Allocate drain-related retained WAL to the retained-WAL estimate.

An audited snapshot with 141.53 GB available on the mount and a 100 GB floor
leaves 41.53 GB before the other deductions. A second copy the size of the
approximately 27 GB ordered follower lookup index would leave 14.53 GB before
retained WAL, sort scratch, unrelated growth, and drain. For example, adding
3 GB of sort scratch, 2 GB of retained WAL, 7 GB of unrelated growth, and 1 GB
of drain leaves 1.53 GB for permanent growth. These are illustrative inputs.
The production rebuild size, achievable reclamation, rollback space, and
maximum concurrent usage require separate measurements and operator approval.

### Invalid events

Invalid relay payloads are not dropped silently. They are written to `invalid_events` with error code, message, optional payload, and relay source when available.

If payload trimming is enabled, older rows may keep metadata (`error_code`, `error_message`, relay, timestamps) while `raw_payload` is intentionally cleared to reduce storage pressure.

Primary inspection endpoint:

- `GET /admin/v1/invalid-events`

## What to inspect first

When something breaks, check in this order:

1. Is `api` alive and `ready`?
2. Is Postgres reachable and applying migrations cleanly?
3. Are relay checkpoints moving, stalled, or failing?
4. Is the job backlog growing or are jobs going `dead`?
5. Is the invalid-event rate spiking?
6. Do derivation versions show `rebuild_pending`?

Useful endpoints:

- `GET /health`
- `GET /ready`
- `GET /admin/v1/system`
- `GET /admin/v1/relays`
- `GET /admin/v1/relays/suggestions`
- `GET /admin/v1/jobs`
- `GET /admin/v1/invalid-events`
- `GET /admin/v1/derivation-versions`
- `GET /admin/v1/rebuilds`

## Troubleshooting flow

### API returns `503` on `/ready`

- Check Postgres availability first.
- Check whether startup migrations failed.
- Check `GET /admin/v1/system` once admin auth is configured.

### Ingest appears stalled

- Inspect relay checkpoint freshness.
- Check whether configured relays are disabled or backing off.
- Verify `INGESTOR_RELAY_URLS`, allowlist, and filter group configuration.
- Remember that `default_v1` must always exist and remain the active-safe baseline, even when you provide additional groups through `INGESTOR_FILTER_GROUPS_JSON`.

### Raw events exist but projections look stale

- Check `GET /admin/v1/jobs` for backlog or dead jobs.
- Check derivation versions for `rebuild_pending`.
- Trigger a scoped or full rebuild if the projection logic changed or a worker was down.

If this is a performance regression rather than a correctness regression, check [performance.md](performance.md) for the current evidence-backed tuning log and benchmark commands used for before/after comparison.

### Invalid event volume spikes

- Inspect `GET /admin/v1/invalid-events`.
- Look for relay-specific issues, malformed client traffic, or a validator change.
- Treat spikes carefully before loosening validation, since invalid storage is part of the safety boundary.

## SLO-driven triage

Use [slo.md](slo.md) as the reliability contract, and this page for action-oriented checks.

- API availability/latency SLOs:
  - Start with `nostrmash_api_requests_total` and `nostrmash_api_request_duration_seconds`.
  - Use `http.request -> query.* -> store.*` traces to localize slow/failing segments.
- Ingest freshness SLO:
  - Start with `GET /admin/v1/relays` checkpoint freshness (`updated_at`) and status.
  - Correlate with ingest counters and `ingest.live.handle_event`/`ingest.backfill.*` traces.
- Worker/queue SLO:
  - Start with `nostrmash_worker_jobs_total`, queue operation metrics, and `GET /admin/v1/jobs`.
  - Use `worker.job.execute` and queue/store spans to separate derivation vs queue-state-transition issues.
- Rebuild/replay SLO:
  - Start with `GET /admin/v1/rebuilds` and `GET /admin/v1/derivation-versions`.
  - Correlate with worker queue/store telemetry before changing concurrency or retry policy.

## Alert response playbook

Alert rules are defined in `observability/alerts/core_workflow_alerts.yml`. Use this map for first response:

- `NostrMashAPIDown`
  - Meaning: Prometheus cannot scrape `api:8080/metrics` for 2m. This is the operator-facing signal for Traefik `503 no available server`.
  - Check next: Coolify API container status, `docker events` / OOM kills at the 512MiB default cap, then `GET /health` vs `GET /ready`.
- `NostrMashAPIRestarted` and `NostrMashAPINotReady`
  - The restart warning covers multiple restarts within 15 minutes or a restart without a verified revision change and a successful database readiness probe. Check Coolify deployment records and the API container's restart count and OOM status.
  - Grafana records a single healthy revision change in **Retention and deployments**. A failed readiness probe for two minutes has its own warning.
- `NostrMashAPIHighErrorRate`
  - Meaning: sustained API `5xx` ratio above SLO early-warning level.
  - Check next: per-route `status_code` mix, then `http.request -> query.* -> store.*` traces.
- `NostrMashAPIErrorBurst`
  - Meaning: HTTP 500 ratio above 5% for 2m. A short burst will not wait out the 15m warning above.
  - Check next: `nostrmash:db_pool:wait_rate5m` and in-use connections. A full API pool returns 500 until the acquire budget is deployed, then 503 `overloaded`.
- `NostrMashDBPoolWaitBurst`
  - Meaning: the pool is above 95% used and callers are waiting, for 2m.
  - Check next: which service holds the connections (`pg_stat_activity.application_name`) and the statement at the top of `pg_stat_statements`. Do not raise `DATABASE_MAX_CONNS` past the per-service ceiling.
- `NostrMashAPICriticalPathLatencyHigh`
  - Meaning: p95 latency of the Postgres store operations behind events/threads/profiles by ID is above target. Measured from `nostrmash_db_operation_duration_seconds` (store layer), not the HTTP handler, so it does not include relay-fallback time on local misses — that has its own alert (`NostrMashFallbackLatencyHigh`). Excludes `/api/v1/search`, which has its own alert below since it fails for unrelated reasons.
  - Check next: DB pool pressure, then dominant query/store spans by `trace_id`. If this alert is quiet but `profiles/{pubkey}`/`events/{id}` still feel slow end-to-end, check `NostrMashFallbackLatencyHigh` and `nostrmash_lookup_fallback_total` instead — that is very likely relay-side, not Postgres.
- `NostrMashSearchLatencyHigh`
  - The end-to-end p95 for `/api/v1/search` exceeded two seconds for ten minutes. Compare the request count with `search_subquery_timing` entries for `route=search`. The logged section times can overlap.
  - For a 64-character hexadecimal identifier, check `notes_ms`, `profiles_ms`, pool waits, and relay fallback on local misses. Reproduce the caller's `include=suggest` setting. For text queries, also check Meilisearch task depth, `meilisearch_indexes_stale`, and `NostrMashMeilisearchSyncLagHigh`.
- `NostrMashDBPoolSaturation`
  - Meaning: pool is near max-open and callers are waiting.
  - Check next: slow query paths, pool sizing, and concurrent worker/API load.
- `NostrMashWorkerDeadLetterRateHigh`
  - Meaning: dead-letter ratio exceeds worker SLO threshold.
  - Check next: `job_type` with highest dead outcomes, derivation errors, queue transition errors.
- `NostrMashWorkerRetryStorm`
  - Meaning: retries dominate recent job outcomes.
  - Check next: dependency errors, derivation regressions, queue contention.
- `NostrMashQueueClaimErrorsHigh`
  - Meaning: workers are failing to claim jobs reliably.
  - Check next: DB health, lock contention, and queue table pressure.
- `NostrMashIngestLikelyStalled`
  - Meaning: durable live checkpoint freshness is stale for sustained period.
  - Check next: relay checkpoint freshness (`GET /admin/v1/relays`), relay reachability, ingest traces.
- `NostrMashRebuildProcessingSlow`
  - Meaning: one or more active rebuilds are aging beyond expected scoped duration.
  - Check next: `GET /admin/v1/rebuilds`, rebuild active-age gauge, worker queue/store bottlenecks.
- `NostrMashRebuildJobsDead`
  - Meaning: rebuild jobs are dead-lettering; rebuild recovery is failing.
  - Check next: rebuild run status (`GET /admin/v1/rebuilds`), dead-job error payloads, and worker/store traces.
- `NostrMashTrustRunStuck`
  - Meaning: at least one trust run has remained active beyond the expected phase window.
  - Check next: `GET /admin/v1/trust/runs`, current phase metadata/error fields, trust queue health, and `trust_worker` logs.
- `NostrMashTrustSnapshotStale`
  - Meaning: the most recent successful trust snapshot is older than the freshness target.
  - Check next: trigger or inspect `POST /admin/v1/trust/runs`, verify `trust_worker` liveness, and confirm Redis/Postgres trust phases are completing.
- `NostrMashAccountStatsSnapshotStale`
  - Check the worker scrape, `nostrmash_account_stats_snapshot_refresh_failures_total`, and the worker's `account_stats_snapshot_refresh_failed` logs. The age comes from the committed `account_stats_30d` row. The API can fall back to live calculation when the row reaches fifteen minutes.
- `NostrMashRelayWindowSnapshotStale`
  - Meaning: the homepage `home_window_24h` snapshot is older than 15 minutes (refresh runs every 5m, with one retry on failure).
  - Check next: worker `relay_window_snapshots_refresh_failed` logs (often `statement timeout` on the 7d `event_relays` aggregate under retention IO), worker liveness, and whether a retention catchup is saturating disk. Refresh transactions raise `statement_timeout` to 100s locally; sustained failures usually mean heavier IO contention than a single retry can absorb.
- `NostrMashTrustRetryStorm`
  - Meaning: trust sync/compute/promote phases are retrying at an unhealthy rate.
  - Check next: retry-heavy `job_type` values, trust phase error fields, Redis reachability, and backing store latency.
- `NostrMashFallbackFailureRatioHigh`
  - Meaning: per-entity fallback `error` ratio is elevated relative to `attempt`.
  - Check next: compare `nostrmash_lookup_fallback_rejections_total` and `nostrmash_lookup_fallback_timeouts_total` by `entity` and `surface`. Bounded fallback allows at most one optional lookup across the configured two or three slots. The `capacity_exhausted` error class identifies work shed before a relay connection. Use `nostrmash_direct_lookup_outcomes_total` by `surface`, `caller`, and `result` to compare local hits, relay recovery, completed relay misses, and transient failures. Client types are coarse HTTP hints, including the web frontend’s self-reported client label. The public error response log records whether the caller received the default 404 or opted into 503. Earlier releases could count incomplete responses as fallback misses. Use the direct outcome metric to compare the share of requests recovered or left unresolved after the rollout.
- `NostrMashFallbackLatencyHigh`
  - Meaning: per-entity fallback p95 is above 1.5 seconds for 10 minutes with sustained volume. Prometheus waits 15 minutes after the condition clears before resolving the warning.
  - Check next: inspect timeout counts by surface and the relay pool in the `relay_fallback_enabled` startup log. Deployments with registry selection enabled also log refreshed event relays in `relay_fallback_event_relays`. Use `nostrmash_lookup_relay_phase_duration_seconds` to compare WebSocket connection setup with the time from REQ to the end of the read. Break down by `relay_group`, `phase`, and `result`. Exclude `canceled` when comparing p95 because a sibling relay can satisfy the request. Compare timeout rates and successful recoveries over the same window before tuning the relay pool or deadline.
  - For a relay lookup canary, compare the combined direct `busy`, `incomplete`, `timeout`, and `relay_error` share over windows with comparable volume and surface mix. Compare profile recovery and the signed metadata versions on the same audit cohort. The execution histogram and per-relay read issue counts identify early stops and incomplete coverage. Profile comparison ends after a 200ms window once all requested keys have attributable metadata from the last 30 days. Older or missing metadata keeps the existing relay deadline.
  - A missing profile or metadata older than 30 days can trigger one secondary relay lookup through the shared optional slot when a guarded writer is configured. The refresh is limited to one job at a time, one start every five seconds, and one attempt per key every ten minutes. Configure additional secondary relays with `API_RELAY_FALLBACK_PROFILE_REFRESH_URLS`. Refresh outcomes distinguish successful guarded recovery and updates from read or admission failures.
  - For the profile relay canary, set `API_RELAY_FALLBACK_PROFILE_URLS=wss://purplepag.es,wss://relay.primal.net,wss://relay.momostr.pink` with three lookup slots and one optional slot. Test the relay pool with parallel reads first. In a separate canary, set `API_RELAY_FALLBACK_PROFILE_HEDGE=true` to start the first two relays together and delay the third. The third starts after 250ms without fresh attributable metadata, or immediately if both reads have finished without it. It shares the original deadline. Compare the hedge counter, direct unresolved outcomes, profile recovery, freshness, and p95. Set `API_RELAY_FALLBACK_PROFILE_HEDGE=false` for the parallel control.
  - Set `API_RELAY_FALLBACK_USE_REGISTRY=true` to derive a lookup pool from active or pinned TLS relays with recent successful probes. An API without configured endpoints can bootstrap from a populated registry. Registry seeding and discovery run separately from request handling. Guarded event persistence uses the configured-only profile of the service and its existing admission policy. Relay hints can select a recently healthy relay already in the effective pool.
  - The API uses the configured relay order, or the registry order when registry-backed selection is enabled. Dial cooldown and vetted event hints still apply under the configured fan-out. The historical adaptive-ranking flag preserves bounded admission for existing configurations. It no longer starts active ranking trials.
  - Qualify against the last adaptive release with equal slots, fan-out, input mix and pool. Compare validated hits per 1,000 eligible lookups, complete misses, temporary outcomes, p95/p99 and relay REQs. Compare at least two matched peaks before promotion and repeat the yield comparison across peak days. Restore the previously qualified release if useful results or tail availability regress.
  - The canary tests the last relay alongside the same leading relays, independently for a single exact event or a single profile. It samples about one in twenty primary lookups, starts at most one trial every five seconds, and sheds trials when the shared optional slot is unavailable. Each candidate and incumbent needs 20 samples within two hours. Selection uses additional valid notes or newer signed profile versions delivered within the serving budget. Promotions require a measurable gain and acceptable unresolved rate, per-relay p95, and profile freshness regressions. Evidence resets when the controls change or the API restarts. Profile ranking uses parallel reads. When profile hedging is enabled, the API only learns the exact-event ranking.
- `NostrMashLocalMissRatioHigh`
  - Meaning: per-surface local cache/index hit ratio degraded for fallback-enabled lookups.
  - Check next: ingest freshness/checkpoints and recent data locality.
  - Compare `nostrmash_recovered_note_age_seconds_bucket` for recent recoveries and `result="outside_retention"` for notes the writer served through the retention boundary. Pair those counts with `relay_miss`, `incomplete`, `timeout`, and `relay_error` in the direct outcome metric. An unknown ID has no signed timestamp, so an unresolved lookup has unknown age and coverage.
  - When the observer repeatedly holds intake for `queue-search-depth` and the search backlog clears on the next sweep, compare a shorter `NOSTRMASH_LIVE_MEILISEARCH_SWEEPER_INTERVAL` at the same concurrency, batch size, relay pool, and write budget. The epoch default is ten seconds. Measure the held fraction, search queue age, worker batch failures, and database waits. Treat analytics and profile-statistics holds as separate queue symptoms.
  - Use the sampled fresh-note recoveries by relay to shortlist live ingest sources with coverage gaps. Confirm these counts alongside checkpoint freshness, independent first-sighting evidence, and receipt processing by relay. Change one source at a time within the same ingest attempt and write budgets. A fast response or a high first-recovery count alone can reflect the current lookup ordering.
  - Guarded note-summary recovery backfills attributable notes on demand. On retryable failures, the API can queue up to 16 distinct recovered IDs in memory. A single worker attempts each note up to twice using fresh original receipts and the existing writer quota. It checks for a local copy and rechecks visibility before writing. Use `nostrmash_note_recovery_total` and the sampled repeat-read counters to verify that the next request can use the local copy. The canonical writer handles retention and deletion for every attempt.
  - Compare the bounded direct wait at three active slots and one optional slot against the preceding release at the same limits. Native exact callers can wait up to 175 ms inside their lookup deadline, with at most three waiters. Optional work continues to shed immediately. Concurrent compatible exact-note calls share in-flight relay work. A completed miss can suppress a repeat read for ten seconds at the same relay order.
  - Compare equal peak windows for repeat local hits, direct capacity rejections and incomplete reads, note recovery, profile freshness, and fallback p95. Check the ranking skip counters for persistent cooldown or capacity pressure before changing the trial budget. Evaluate Telegram sends and firing warnings across several days of similar traffic. Use `sum(increase(alertmanager_notifications_total{integration="telegram"}[24h]))` for notification attempts and the matching `alertmanager_notifications_failed_total` counter for delivery failures. Compare those with firing lookup alerts to distinguish fewer warnings from a delivery problem.
- `NostrMashRetentionPurgeRepeatedFailures` and `NostrMashRetentionRunOverdue`
  - Open **Retention and deployments** in Grafana. Compare the target's latest success with its worker error. A successful empty batch counts as recovery. Inspect the specific database error before changing batch size or retry settings.
  - The overdue warning allows two configured intervals and five minutes of grace. Only enabled loops publish their schedule. On upgrade, a target with repeated errors and no observed successful batch in the previous day carries its warning forward. The 24-hour error count remains available for trend review.
  - Scheduled maintenance passes (the search-document trim and orphan pruning, `applied_stat_deltas`, and the trust retention hooks) retry a failed pass after one minute, then double the wait up to one hour or the pass interval. The `maintenance_schedule_failed` log line carries `consecutive_failures` and `retry_in`. Restarting the worker retries at once.
  - `bridged_events` skips an event whose rows stay locked and continues with the batch (`skipped_locked` in `bridged_event_retention_purged`). It reports an error only when a batch deletes nothing because every event it tried was locked. Look for the long transaction holding those rows.
- `NostrMashRetentionBatchDurationHigh`
  - Meaning: a retention purge/prune/groom DB operation has sustained high batch p95 latency (6h p95 > 30s for 3h).
  - Check next: `nostrmash:retention:batch_duration_p95_seconds:6h` by `operation`, worker retention logs, and EXPLAIN for that query. Prefer query shapes whose cost is bounded by the batch/backlog, not total table size (no correlated self-EXISTS / full-table GROUP BY on each tick).
- `NostrMashEventTagsJunkCatchupSustained`
  - Meaning: `event_tags` retention is deleting at a sustained catchup rate for 12h+.
  - Check next: ingest allowlist/`ShouldPersist` regressions, whether new junk tag classes are being written, and `event_tags_retention_*` worker logs.
- `NostrMashDatabaseGrowthSustained`
  - Meaning: global database growth rate is above 400 MiB/hour for the 6h derivative window. Sustained growth is about 290 MiB/hour. The rate ignores zero samples of `nostrmash_storage_database_bytes`, which an API process can export before its first collection.
  - Check next: heavy-table growth (`nostrmash_storage_table_bytes{table}`), retention throughput, and expected ingest/rebuild workload.
- `NostrMashInvalidEventsGrowthHigh`
  - Meaning: `invalid_events` is growing faster than expected.
  - Check next: malformed relay/client sources, validator behavior changes, and invalid-event retention purge effectiveness.
- `NostrMashMeilisearchSyncLagHigh`
  - Meaning: the oldest `pending_meilisearch_syncs` row has been waiting 5m+ for 10m while the queue is non-empty — the sweeper is running but cannot keep up.
  - Check next: Meilisearch CPU/health (`docker stats`, `GET /health`), `WORKER_MEILISEARCH_SWEEPER_*` tuning, and whether a concurrent `FullSync` is competing for the same per-index task queue.
- `NostrMashMeilisearchSweeperStalled`
  - Meaning: no Meilisearch sweeper batch (success or error) has completed in 15m while the queue is non-empty — every sweeper goroutine is hung, not just slow. Seen in production as `pending_meilisearch_syncs` growing for hours with the sweeper's processed counter completely flat.
  - Check next: restart the `worker` container to clear stuck goroutines (queue should start draining within seconds); `WORKER_MEILISEARCH_SWEEPER_BATCH_TIMEOUT` bounds each goroutine so a recurrence should self-heal within that timeout instead of hanging indefinitely. If it recurs, check Meilisearch CPU/health for the underlying cause.
- `NostrMashRelayIntelStatsStale`
  - Meaning: the worker's role-stat snapshot is older than 30 minutes. Rankings keep serving the previous snapshot. `GET /api/v1/relays/popular` is a different query and can still be fresh.
  - Check next: worker logs for `relay_intel_stats_refresh`. The membership phase has a two-minute statement timeout. A missing `000133` migration leaves this gauge untouched.
- `NostrMashWorkerBackgroundLoopErrors`
  - Meaning: a worker loop outside the job queue logged more than 20 errors in 30 minutes. The `loop` label names it.
  - Check next: that loop's error log. `relay_intel_stats_refresh` is the statistics rebuild, `relay_intel_canonical_repair` is tie repair and deletion notices, and `spam_rank_refresh` is one ranking target.
- `NostrMashRelayIntelProbeErrors`
  - Meaning: active probes are failing. Probes are off unless `RELAY_INTEL_ACTIVE_PROBES=true`, so this stays quiet on the default deployment.
  - Check next: worker logs and the probe budget. Do not raise the hourly budget to push through errors. Gift-wrap probes are unimplemented and do not count as this alert.

## Debug and build identity

Debug listener configuration:

- `DEBUG_ADDR` enables an auxiliary pprof HTTP server.
- API debug server requires `ADMIN_BEARER_TOKEN`; if token is not configured, API debug server remains disabled even when `DEBUG_ADDR` is set.
- Worker and trust-worker debug servers are unauthenticated; bind only to localhost/private addresses.

Common incident commands:

- CPU profile (30s): `go tool pprof http://<addr>/debug/pprof/profile?seconds=30`
- Heap profile: `go tool pprof http://<addr>/debug/pprof/heap`
- Goroutines dump: `curl http://<addr>/debug/pprof/goroutine?debug=2`

Security/access caveats:

- Never expose debug endpoints on public interfaces without network controls.
- Prefer temporary enablement during incidents.
- Treat profile data as sensitive operational data.

## Backup and restore cautions

Postgres holds more than application data. It also holds queue state, relay checkpoints, invalid payloads, and derivation version metadata.

Operationally that means:

- take consistent Postgres backups
- do not treat projections as the only thing worth preserving
- after restore, prefer rebuilding projections rather than patching tables by hand
- never modify old migration files in place after a database has seen them

If projections are suspect after restore, rebuild them. If canonical raw storage is suspect, treat that as a data integrity incident.

For release-time schema change risk decisions, follow [migrations.md](migrations.md) and [../RELEASE.md](../RELEASE.md) together.

## Storage and retention observations

Run `scripts/ops/observe-storage-relations.sql` as a read-only catalog report next
to an existing observer sample. Supply the actual deployment SHA and budget
digest. Keep the report private with the matched filesystem and Meilisearch
sample. The lease publisher does not consume this report. Compare samples from
the same database, release and budget. A changed filenode or reset counter
breaks the series. Compare each index with its own prior allocation at similar
live row counts. Use multiple vacuum and refill cycles before attributing
stable physical allocation to reuse. Unclassified user tables and database
bytes outside those relations are visible separately.

Use `observe-replaceable-retention.sql` with matching `cutoff` and
`frontier_start` around a scheduled sweep. Split a full 2,000-row section into
smaller windows before treating the sample as exhaustive. The authored queue
page can identify missing sources. A first-seen frontier cannot. The oldest
eligible age is relative to the sampled cutoff.

For claims and SQL search maintenance compare
`nostrmash_retention_scan_rows_total{action="scanned"}`,
`action="changed"` and `nostrmash_retention_scan_wraps_total`.
These counters use the stored cursor target names
`applied_stat_deltas`, `search_documents_orphan` and
`search_documents_trim`. A wrap confirms a successful cursor reset,
including on an empty final page. The `retention_scan_invocation` worker log
reports commits and elapsed time since the current invocation began. An
invocation can resume an earlier pass. Check the persisted schedule and
process resets when summing observations across restarts.

For a useful-ingestion shadow comparison, record guarded attempts and
outcomes using `nostrmash_ingest_live_relay_slot_attempts_total` and
`nostrmash_ingest_live_relay_slot_outcomes_total`. The counters have fixed
slots, with kind and outcome labels where applicable. Map them privately
using the ingestor's `ingest_relay_slot_assigned` logs. The
`nostrmash_ingest_live_relay_slot_assignment` gauge is zero for an inactive
slot. Counters remain cumulative through slot reuse. Discard deltas across a
change in assignment, process restart, or a gap that prevents attribution.
Use subscription coverage for matched time on air. Existing lane counters
include hydration and remain unchanged. Exclusivity and durable survival
still require the bounded, separately matched source cohorts.

## Physical storage pressure

Use actual filesystem available bytes from the mount that contains the workload. The DB ratio tracks database allocation. It omits separate retained WAL, spill files, Meilisearch and other shared consumers. At level 4, new hydration is denied by the existing level-3 behavior and the worker can run existing retention. Candidate intake still follows its configured gate. Check the physical alerts and running jobs independently.

For a proposed deployment, maintenance operation, rebuild, backup or pilot, use the existing host exporter and bounded local PostgreSQL observations. Refresh available bytes, trailing comparable low, measured growth and drain, retained WAL, temp spill, shared consumers and every active reservation. Confirm the mount identity and coverage. The usual minimum operating reserve is 100 GB. Retain the greater proven recovery allowance and the applicable SGI gates.

The advisory evaluator runs from the reviewed operator worksheet.

```sh
python3 scripts/ops/storage-pressure-shadow.py observation.json
python3 scripts/ops/storage-pressure-shadow.py observation.json --previous last-decision.json
python3 scripts/ops/storage-pressure-shadow.py observation.json --collect-root http://localhost:9090
```

| JSON object | Inputs |
| --- | --- |
| `sample` | `mount_id`, `filesystem_at`, `database_at`, `shared_at`, `history_at`, `growth_at`, `history_at`, `growth_at`, `available_bytes`, `recent_comparable_low_bytes`, `database_bytes`, `database_level`, `retained_wal_bytes`, `visible_temp_bytes`, `generated_wal_bytes_per_second`, `meili_bytes`, `other_shared_bytes` |
| `budget` | Matching `mount_id`, `reviewed_at`, `reservations_at`, `reservations_at`, `recovery_reserve_bytes`, `growth_bytes_per_day`, `horizon_days`, `ordinary_incremental_peak_bytes`, `drain_bytes`, `recovery_clearance_bytes`, `retained_wal_ceiling_bytes`, `visible_temp_ceiling_bytes`, `wal_rate_ceiling_bytes_per_second`, `reservations` |
| `budget.reservations` | Outstanding heavy operations with distinct `id`, matching `mount_id`, `owner`, `heartbeat_at` and `remaining_peak_bytes`. Record the inventory observation time even when empty. Use an empty array after checking scheduled and active work. |
| `operation` | `class` chosen from maintenance, deployment, rebuild, backup, search_reindex, pilot or bootstrap. `additional_peak_bytes` includes extra copies, sorting, incremental retained WAL, rollback, peak backup and residues. |

Run the collector on the host. Supply absolute PostgreSQL and Meilisearch data paths under `collector.workload_paths.postgres` and `collector.workload_paths.meili`. Use the host-reachable address of the existing Prometheus. The collector refreshes root identity and observed growth. Keep database and shared-consumer inputs independently measured.

After an authorized dataset reset, record its immutable `epoch.id` and UTC `epoch.started_at` in the operator worksheet and label the independently verified inputs with `sample.epoch_id`. Keep historical Prometheus data. For the first seven days plus the scrape matching allowance, use only post-cutover free-space samples and allow only the `bootstrap` class to pass shadow admission. Review a conservative growth allowance of at least 1 GB/day, nonzero ordinary work and drain budgets, and one batch with at most 1 GB additional peak bytes. Set independent ceilings no wider than 8 GB retained WAL, 1 GiB visible temporary files and 27 MB/s WAL generation. Include other temporary objects in the batch peak, keep the 100 GB reserve, and use tighter validated limits where applicable. Refresh reservations and verify the owner-approved batch and work fences separately. Prior pressure remains subject to recovery hysteresis across the epoch boundary.

Timestamps must be ISO 8601 with a timezone. Use integer bytes and round growth upward. The sampled temp files exclude separate temporary relations, so include these in the measured peak allowance. Allocation already on disk is reflected in filesystem availability. Budget additional overlapping growth once. An unknown value requires an independent check. Compare with the last result to rehearse hysteresis. An advisory result never launches or cancels an operation. Use the existing serialized release procedure and verify ongoing holds before dispatch.

For the existing root exporter, run on the host with `--collect-root` and the existing Prometheus address. Set `budget.mount_id` to root's major:minor device number and `collector.workload_paths` to the two approved absolute host mount paths keyed by `postgres` and `meili`. The collector refreshes filesystem availability, rolling 24-hour minimum and matched seven-day growth. It requires fresh endpoints and at least 95% sample coverage at the configured 30-second scrape. It rejects a mismatch between the live metric and local available bytes greater than 1 GB. After a rebuild or storage change verify that the whole reference window is comparable before using it. Supply the timestamped database and shared-storage observations from the existing read-only checks.

Exit status 0 means the evaluator produced a decision, which may be a hold. Malformed or unavailable telemetry at collection yields exit status 2 and a machine-readable hold. `start_permission` is always false. A launch still requires the operations reservation and a final fresh evaluation under the existing single-start procedure. A stale or disputed reservation remains an outstanding hold until the operator verifies drain. Compare the admission record with the SGI permit before any graph action.

For discovery retention, compare batch success and rows deleted with `nostrmash_trusted_candidate_retention_batch_deferred_rows` by note or profile. A sustained nonzero sample with few deletions means the selected candidates need another pass. Check publisher transactions and row-lock waits before increasing the batch or cadence. This gauge describes the latest successful batch and does not count the whole expired population.

If the reserve is threatened, confirm with a host read, stop new heavy starts, identify the largest changing consumers and active reservations, and page the operator. Prioritize accepted-event integrity and safe drain. Use verified rollback or independent recovery capacity if the margin cannot be restored. Keep the reservation until server-side drain and cleanup have been observed. Never remove PostgreSQL files from the filesystem. Check message receipt, acknowledgement, ingestion progress, readiness and actual available bytes before returning one lane to service.

## Storage reclamation

Retention loops DELETE rows, but Postgres does not return that space to the
filesystem: autovacuum marks dead tuples for reuse, so a healthy steady state
is a database that stops growing, not one that shrinks. Migration 000055
tightens per-table autovacuum thresholds on the churn tables so dead-tuple
pressure stays bounded.

Two operator surfaces make this visible:

- `GET /admin/v1/storage` — per-table size, split by canonical / derived /
  operational tiers.
- `GET /admin/v1/storage/indexes` — per-index `idx_scan` counts (evidence for
  index drops, which stay operator-gated) and per-table live/dead tuple counts
  plus last (auto)vacuum times.

### One-time shrink with pg_repack

After first enabling the retention loops on a database that grew unbounded
(months of firehose with no untrusted-author retention, or before the
`pubkey_references` drop), a large fraction of the biggest tables can be dead
space. To actually return it to the filesystem, run
[pg_repack](https://reorg.github.io/pg_repack/) once, online, per table:

```bash
# requires the pg_repack extension and the matching client binary
psql "$DATABASE_URL" -c 'CREATE EXTENSION IF NOT EXISTS pg_repack'
pg_repack --dbname "$DATABASE_URL" --table events --table event_tags \
  --table event_relays --table jobs --table search_documents
```

Notes:

- pg_repack rebuilds tables online (brief exclusive locks at swap time only)
  and needs free disk roughly equal to the table being repacked — run it
  table-by-table under the storage governor's warn threshold, not at 95%.
- Rewriting `events` also re-compresses `raw_json` with LZ4 (migration
  000055), so the first repack typically shrinks more than dead space alone.
- `VACUUM FULL` is the fallback when pg_repack cannot be installed; it takes
  an exclusive lock for the whole rewrite, so schedule downtime for it.
- This is a one-time cleanup. Do not schedule recurring repacks: with
  retention and autovacuum tuned, tables should plateau on their own.

## Curated data operations

Curated compatibility surfaces are operator-seeded. The runtime does not auto-ingest external curation feeds.

Tables backing curated responses:

- `curated_recommended_reads`
- `curated_reads_topics`
- `curated_featured_authors`
- `curated_creator_paid_tiers`

Operational expectations:

- Seed and update curated rows using controlled SQL migrations or operator runbooks.
- Keep curated updates transactional to avoid partial list states.
- Treat empty curated tables as valid empty-state behavior, not incidents.
- Curated cache responses for reads/topics/authors are exposed as kind-wrapped WS payloads (`10000145`/`146`/`148`) with JSON content derived from curated tables.
- `creator_paid_tiers` first tries event-native output (latest kind `17000` plus referenced `e` events) and falls back to curated normalized output (`10000147`) when source events are absent.
- `user_of_ln_address` resolves from `profiles_latest.nip05` and emits kind `10000138`; ensure metadata ingestion is healthy when troubleshooting LN-address lookup gaps.

For deeper telemetry detail, use [observability.md](observability.md). For rollout safety and policy, use [migrations.md](migrations.md), [compatibility.md](compatibility.md), and [../RELEASE.md](../RELEASE.md).

### Registry and Manager relay probes

Registry's controller owns an anonymous kind-0 check on its five-minute default
schedule, with live, discovery, and extra catalog targets. Relay Intelligence's
worker maintenance loop runs ordinary Manager candidates on roughly 30-second
turns, with a durable claim before network I/O. Only an explicit Registry
`connect_failed` observation from the last two minutes defers an ordinary
Manager candidate. This covers about four Manager turns and expires before
Registry's next default cycle. A later successful handshake restores eligibility
even when the subsequent subscription fails. The scheduler tries the next
shortlisted candidate in the same turn. This deferral happens before the hourly
or per-host budget and leaves scheduled retention reads on their existing
timing and retry policy.

`nostrmash_relay_probe_websocket_dials_total` counts outbound handshakes by family
and outcome. Use `nostrmash_relay_probe_results_total` for Registry checks and
`nostrmash_relay_intel_probe_total` for Manager outcomes, including
`deferred_transport` and `skipped`. Detached verification has its own dial
family. Run `psql "$READONLY_DATABASE_URL" -X -v ON_ERROR_STOP=1 -f scripts/observability/relay-probe-overlap.sql`
to count near-simultaneous same-endpoint visits in a 24-hour snapshot. That count
measures temporal overlap. A Manager visit may make multiple handshakes.

### Shared baseline and outbox pilot

`RELAY_REGISTRY_PROBING_COMBINED_OUTBOX` defaults to false. Set it on the worker
only after all worker replicas have the baseline lease implementation. Registry
probing and Manager active probing must both be enabled. Switch it back to
false to restore standalone visits. Both paths use the same per-endpoint
Registry baseline lease even with sharing disabled.

Only a Manager outbox candidate with an active lease can borrow a Registry
visit. The endpoint must be in the Registry scheduler's current live, candidate
or catalog selection and have no baseline within its configured interval. The
Registry scheduler can win the lease first. Registry keeps its own target
coverage and the shared baseline costs no additional Manager budget claim.
Registry baseline and Manager outbox write distinct outcomes. Manager still
reads basic connectivity and subscription evidence from the Registry rollup.

Signed operations always use Manager's protected dial path. The shared dial
uses the stricter handshake timeout. Endpoints that Registry reaches through a
proxy stay standalone. If the protected handshake fails, the worker releases
the baseline lease for Registry's normal dial. The kind-0 subscription keeps Registry's
configured EOSE deadline. If that deadline exceeds 30 seconds the visit stays
standalone. A rejected anonymous subscription with a usable socket does not
block signed publication. If the socket is already unusable after a failed
baseline, Manager dials again before any publication. A usable anonymous
session can also read the published event. Authenticated publication opens a
separate protected session for anonymous read-back. Gift-wrap and scheduled
retention checks keep their separate sessions.

Compare matched windows with the pilot off and on. Use the actual handshake
counter, including the `combined_baseline_outbox` family and any outbox
fallbacks, divided by Registry baseline results plus finished Manager outbox
checks. Track the share of the existing Registry catalog head with a
`last_eose_success_at` inside catalog freshness, the age of active evidence
by capability in the current role pools, and hourly budget claims by family
using `scripts/observability/relay-probe-overlap.sql`. A controlled relay can
accept the baseline and signed round trip with one handshake. Production
results depend on due-time overlap and the relay's authentication behavior.

### One-shot crawler disk and WAL guard

Use the existing observer with `--once --local-guard <postgres-container> <shared-filesystem-path>` for the one-author proof. Provide `local_limits` with integer `min_free_bytes`, `max_retained_wal_bytes` and `max_generated_wal_bytes_per_second`. Choose these bounds after a matching quiet-window sample and include the operating reserve, additional WAL, rollback, maintenance and in-flight work. The observer uses the existing local Docker PostgreSQL connection for read-only WAL samples. It checks accessible filesystem bytes from the same host and writes a single safe permit only after Prometheus and local pressure pass. It revokes that permit on lost data, disk or WAL breaches, or expiry. Its heartbeat is never renewed and expires within 45 seconds. Recheck the crawler's stopped state and durable drain after the observer exits.

### One scoped current-source refresh

Stage the approved refresh image with the same Balanced generation and digest across the four roles and confirm the installed migration 174 receipt. Keep the crawler disabled until the single-author permit is granted. Before granting it, confirm the local signed current winner and the independently verified signed candidate for that author, their winner ordering, the approved live allowlisted relay, and an empty durable import slot. Leave public graph certification and audience eligibility held.

Use the same Compose pilot overlay and local guard as first import. Issue a process-bound `bounded_refresh_v1` permit with one author, `candidate_event_id`, `predecessor_event_id`, one relay, one request and one import attempt. Allow at most 64 total touched follower edges. The total WAL reservation includes both `max_wal_bytes_per_attempt` and `retirement_wal_bytes`. The latter prices a possible later operation. Set an expiry within the observer's reviewed 45-second heartbeat with a five-minute maximum including cleanup. The signed winner, actual request debit, pending slot, directed edge changes and exact lease settlement must all agree. An unchanged or unrelated winner, a crash with unreconciled work, an unexpected transition or a lost resource lease ends the canary. Revoke the grant, wait for terminal work and restore the held configuration. Keep a successfully installed signed winner and its durable graph state.

Use [the read-only retirement inventory](../scripts/ops/crawl-retirement-observe.sql) to reconcile the exact predecessor obligation. The queue holds at most 32 obligations and prevents further refresh admission when full. A predecessor remains protected by ordinary retention until a separate reviewed retirement permit is executed. Any later `scoped_retirement_v1` permit names the exact event, a positive WAL cap, an expiry at most 15 seconds away and, on retry, the recorded `expected_spent_at`. Use `worker crawl-retirement <operator-permit.json>` with the same generation-pinned deployment environment. Reserve a new operation after a rolled-back spend and report its actual WAL. The current-source grant cannot authorize a predecessor deletion.

The first-import observer can resume an existing adaptive grant after a generated-WAL rate brake using `--resume-after-wal-brake`. It cancels the current request context immediately and continues sampling the original cluster WAL reservation. Recovery requires 30 consecutive seconds at or below 75 percent of the existing rate cap, timely aggregate and local telemetry, and a still-current grant. The readiness check reconciles the durable slot before dispatch. The observer stops on any other pressure failure, grant exhaustion, expired heartbeat, changed scope or lost telemetry. An observer restart requires a fresh ingestor nonce after the outstanding work has settled. Recovery within the grant never refills spent requests or extends work already dispatched.

### Sparse observed follower certificates

After the independently approved migration 172 and cooperative upgrade of graph, deletion, retention and repair writers, use [the bounded certificate script](../scripts/ops/observed-audience-certify.sql) for a single approved account at a time. Registration takes a short NOWAIT table lock and verification separately uses a 75 ms lock timeout, a five-second statement deadline and a maximum of 42,000 candidate edges. Measure stored legacy count, proof status, certified count, elapsed time and WAL before selecting the next target. An oversized or conflicting proof stays unavailable. Underlying repairs require separate preparation and approval.

The count certifies the locally indexed, non-self projection and its stored source provenance. A signed relationship check follows the separate membership contract. Leave audience exposure disabled during enrollment. Stop enrollment on contention, unexpected aggregate pressure or repeated proof failures. The sparse records can stay in PostgreSQL during an application rollback to a compatible writer. Drain any writer that lacks the full affected-target lock protocol before enrolling or altering certificates.

### Qualification shadow rollout

Release migration 173 separately on schema 172 with the cooperative graph writer upgrade complete. Keep the shadow worker and the public qualified audience reads disabled. The staged publisher needs a complete genuine reachability refresh at the existing trust depth of at least three. Keep the deployed voter, ingest, retention and seed policy settings.

For a separately authorized shadow, start with one generation and record its pinned snapshot, moderation revision, time withheld, spill and temporary relation sizes, generated and retained WAL, the largest pending dirty batch and its drain rate. Compare signed contact-list writer latency and worker queue behavior with a matched disabled window. Stop at 150 seconds for any aggregate statement, at 180 seconds for a worker slice, or if a generation still cannot publish before the next 30-minute snapshot cadence. Stop sooner on stale or missing pressure measurements, any failed trust publication, a new memory-limit event, or when the existing production SLOs breach their windows. The applicable limits include oldest derivation work exceeding 10 minutes with a growing queue, 1% worker dead letters with meaningful volume, 1.5-second critical database p95, 2-second search p95 and pool occupancy over 90% with more than 0.20 waits per second. Set the retained WAL and temporary byte stops before activation using matched post-migration quiet measurements, the 100 GB operating reserve and separate rollback, maintenance and abort holds.

On a hard stop, keep public reads disabled, stop the shadow worker and run [the fenced pause script](../scripts/ops/qualified-audience-pause.sql). It changes only readiness and capture state. It refuses to wait behind active writers or a publisher. The schema and prior staging remain available for diagnosis, and the next authorized publisher must rebuild before becoming ready. Verify observed counts, normal trust publication and the legacy trusted counter after the stop. Roll back application code only to a writer compatible with both installed trigger sets.

### One supervised qualification generation

Keep the legacy shadow startup flag and public qualified reads disabled. Use
the exact verified trust-worker image and its existing database configuration.
The operator starts a single separate process after deployment settles. For
example, on the host use the reviewed JSON pressure policy and the existing
trust container as follows.

```sh
python3 scripts/ops/qualified-audience-shadow-once.py policy.json POSTGRES_CONTAINER / \
  -- docker exec -i TRUST_WORKER_CONTAINER /app/trust_worker qualification-shadow-once
```

Check the executable path for the verified image. The policy reuses the
reviewed Prometheus thresholds. It requires fresh checks named
`queue_age`, `dead_letter_ratio`, `api_errors`, `critical_db_latency`,
`db_pool_utilization`, `db_pool_waits`, `trust_idle`,
`trust_publication_age` and `trust_memory`. It also requires current disk, retained WAL,
WAL-rate and total generated WAL limits in `local_limits`. Preserve the 100 GB
operating reserve and the independently calculated scratch, ambient growth,
rollback and stop allowances. Confirm no incompatible trust, crawler or
maintenance work is active. The supervisor closes stdin on any missing or
breached control. The worker rejects stale observations and ends after the
first ready generation or the first hard stop.

Use a role with an enforceable session cap. The command accepts an existing
`temp_file_limit` of at most 1 GiB or sets and verifies that limit for its own
transactions. An unlimited session without the required privilege fails
before publication starts. Parallel query workers are disabled, work memory
is 16 MiB per operation and hash memory uses the same multiplier. The
statement, transaction and generation limits are 150, 155 and 180 seconds.
The publisher stops if a sampled dirty backlog exceeds 16,384 distinct
targets. This last threshold is a stop check between work slices. Writers can
still add targets until the capture fence or finite expiry takes effect.

Capture live database and disk pressure, generated and retained WAL, scratch
usage and the working-relation sizes alongside the logged electorate, target,
reconciliation and stage timings. Any limit breach, lost seal or moderation
change stops the attempt without a second aggregate. Confirm phase
`disabled` after completion. If the session was lost, verify the original
expiry and run `scripts/ops/qualified-audience-pause.sql` once the publisher
and graph writers permit the pause fence. Keep public reads disabled and
preserve the last observed counters and legacy trust policy.
