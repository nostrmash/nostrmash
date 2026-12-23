# Coolify Deployment

Use this page when you want the production-oriented Coolify layout. The local development stack lives in [`../docker-compose.yml`](../docker-compose.yml); this document covers the shape where Postgres and Redis are managed separately and only the runtime services live in the application stack:

- `api`
- `ingestor`
- `worker`
- `trust_worker`

Use [`../docker-compose.coolify.yml`](../docker-compose.coolify.yml) as the Compose source for this setup.

## Why this layout

The checked-in [`../docker-compose.yml`](../docker-compose.yml) is a local/dev stack. It bundles `postgres` and `redis` and publishes their ports to the host.

For Coolify production deployments:

- let Coolify manage `Postgres`
- let Coolify manage `Redis`
- run only the NostrMash binaries in the application stack
- expose the `edge` service publicly (nginx cache in front of `api`); keep `api` internal

## Coolify resources

Create these resources first:

1. A Postgres resource, ideally `postgres:18-alpine`
2. A Redis resource, ideally `redis:7-alpine` or `redis:7.2`

Keep both internal-only:

- do not enable public proxying
- do not expose public ports
- enable persistent storage

### Redis memory bounds

Coolify's **Maximum Memory Limit** is a Docker/cgroup OOM kill cap. It is not Redis `maxmemory`. Set both:

1. Coolify resource limit (example): `4g`
2. Coolify **Redis Conf** (Configuration → Redis Conf):

```conf
appendonly yes
maxmemory 3gb
maxmemory-policy allkeys-lru
```

Keep Redis `maxmemory` below the Coolify memory limit so Redis evicts before the kernel kills the container. After saving Redis Conf, restart the Redis resource so Coolify regenerates compose with the `redis.conf` bind-mount.

## Coolify application

Create a Docker Compose application from this repository and point Coolify at:

```text
docker-compose.coolify.yml
```

The Compose file builds the repo `Dockerfile` **once** (only the `api` service has a `build:` block) and starts the services from the shared `nostrmash:coolify` image:

- `migrate` via `/app/migrate` (one-shot, applies schema migrations and exits)
- `api` via `/app/api` (internal)
- `edge` via `nostrmash-edge:coolify` (nginx image with the checked-in config baked in; public HTTP/WS entry; caches `GET /api/v1/discovery/*`)
- `ingestor` via `/app/ingestor`
- `worker` via `/app/worker`
- `trust_worker` via `/app/trust_worker`

### Migrations run before serving

The four long-running services set `MIGRATE_ON_BOOT=false` and declare `depends_on: migrate: condition: service_completed_successfully`. Each deploy therefore applies pending migrations exactly once, in a container that has **no healthcheck racing it**, before any serving process starts; the serving processes additionally verify the schema is at head (waiting up to 5 minutes) before accepting work. See [migrations.md](migrations.md) for the full posture. A failed migration fails the deploy while the previous stack stays up.

### Inactive contact-list recovery mount

The ingestor mounts `/var/lib/nostrmash/contact-crawl` on the host as a read-only directory at `/run/nostrmash/contact-crawl`. `NOSTRMASH_CRAWL_PILOT_CONTROL_DIR` overrides the host path. An empty directory is the normal disabled state. Keep `INGESTOR_CONTACT_CRAWL_ENABLED=false` for the preparation release and verify the actual container mount and flag after deployment.

For a separately authorized proof, precreate or verify the host directory with owner `root`, the actual ingestor reader GID and mode `0750`. Keep the observer on the host and publish the file as `0640` with the same reader group. Confirm the ingestor can read an atomically replaced stop file and cannot write through the mount. Use the existing permit watcher and one-shot observer procedure in [Operations](operations.md). The mount and path do not grant permission to crawl.

### Public domain goes on `edge`

Attach the Coolify public domain to the `edge` service, not `api`. `edge` is a small nginx reverse proxy that:

- caches `GET /api/v1/discovery/*` using the origin `Cache-Control` / `CDN-Cache-Control` headers (60s trending, 10m public stats, 1h related)
- proxies `/primal/ws` with Upgrade headers and no cache
- proxies everything else through to `api` uncached

A cache hit is visible as `X-Edge-Cache: HIT`. Existing deploys that already point the domain at `api` keep working; they just miss the local cache until the domain is moved. The nginx config is copied into `nostrmash-edge:coolify` at image build time — do not bind-mount it from the host (Coolify's persistent app directory is not a git checkout; deploy #189 failed that way).

### Cloudflare in front (the real CDN)

Cloudflare does **not** cache `application/json` by default, even with correct `Cache-Control`. After `edge` (or `api`) is publicly reachable through Cloudflare, add one Cache Rule:

1. Cloudflare dashboard → the zone → Caching → Cache Rules → Create rule
2. If incoming requests match: URI Path starts with `/api/v1/discovery/`
3. Then: Eligible for cache, Edge TTL = Respect origin, Browser TTL = Respect origin
4. Place the rule above any “bypass cache” rule for `/admin` or `/primal/ws`

The API already sends `CDN-Cache-Control` and `Surrogate-Control` mirroring each discovery family’s TTL plus `stale-while-revalidate`, so the edge stays no staler than the in-process cache. Confirm with `CF-Cache-Status: HIT` on a repeated `GET /api/v1/discovery/notes/trending?...`.

Do not cache `/admin/*`, `/primal/ws`, or any request carrying `Authorization`.

### Healthchecks (why Coolify shows "unknown")

A Docker Compose application in Coolify has **no per-service Healthcheck field** in the UI. Coolify reads each service's `healthcheck` from [`../docker-compose.coolify.yml`](../docker-compose.coolify.yml). Without that block, every service stays `unknown`.

The checked-in probes are liveness only (process is listening):

- `api`: `GET /health` on `:8080` (`busybox wget`; the runtime image does not install GNU wget)
- `edge`: `GET /health` on `:8080` (official nginx image ships `wget`; proxied through to `api`)
- `ingestor` / `worker` / `trust_worker`: `GET /metrics` on `:9090` (same)
- `meilisearch`: `GET /health` on `:7700` (official image ships `wget`)

Do not point these at `GET /ready`. That fails when Postgres blips and would mark the API container unhealthy.

After a redeploy that includes this Compose file, Coolify should show `healthy` / `unhealthy` instead of `unknown`. These checks do not replace Prometheus alerts.

### Redeploy reliability

Coolify has no auto-retry for a failed Compose deploy. Two build flakes have aborted `nostrmash-prod` while the previous stack stayed up:

1. **Four-way image unpack race.** All four binaries used to declare `build:` against the same `nostrmash:coolify` tag. Coolify's `docker compose build` then compiled the Dockerfile in parallel and raced on unpack (deploy #186: `DeploymentException` mid-`unpacking to docker.io/library/nostrmash:coolify`). Only `api` now has `build:` for that image; `edge` builds a separate `nostrmash-edge:coolify` tag.
2. **Alpine CDN blip** during `apk add` (deploy #181: DNS to `dl-cdn.alpinelinux.org`). The build stage retries `apk add git` and fails over to `mirror.alpinelinux.org`. The runtime stage does not call `apk` at all.
3. **Host bind-mount of `nginx.conf`.** Coolify resolved `./deploy/edge-cache/nginx.conf` against the persistent app directory, which is not the git checkout. Docker created that path as a directory and runc refused to mount it over the image file (deploy #189). The config is now `COPY`ed in `deploy/edge-cache/Dockerfile`.

Production push deployments are disabled. The [published-release dispatcher](release-rollback.md#published-release-input) owns the exact production pin and deployment lock. If a rollout fails, inspect the dispatcher receipt and Coolify deployment before attempting recovery. Use the existing recovery procedure for an unresolved deployment.

### Why Coolify shows "1x restarts" after a redeploy

That counter is Docker `RestartCount`, not a Coolify decoration. Compose starts `api` and `meilisearch` at the same time. The API used to call Meilisearch `Connect()` (a hard `GET /health`) during process init; Meilisearch is often still binding `:7700` for 15–20s, so the API exited and `restart: unless-stopped` brought it back once.

The API and worker now construct the Meilisearch client without pinging, then retry index setup for up to 90s and continue if Meilisearch is still down (search falls back to Postgres). A leftover `1x` on an *old* container from before this change is expected; new deploys should stay at `0` restarts unless something else actually crashes.

## Public routing

Attach the public domain only to the `api` service.

Use internal port:

```text
8080
```

Do not expose public domains for:

- `ingestor`
- `worker`
- `trust_worker`

## Required environment variables

Set these in the Coolify application:

```bash
DATABASE_URL=<coolify-postgres-internal-url>
ADMIN_BEARER_TOKEN=<long-random-secret>
INGESTOR_RELAY_URLS=wss://relay.primal.net,wss://relay.damus.io,wss://nos.lol
INGESTOR_RELAY_ALLOWLIST=wss://relay.primal.net,wss://relay.damus.io,wss://nos.lol
```

For a production runtime role, run [`bootstrap-runtime-role.sql`](../scripts/ops/bootstrap-runtime-role.sql)
in the application database as the identity used by the one-shot migrate service. Set the runtime
role’s password with psql’s `\password nostrmash_runtime` command, then set the runtime-only
Coolify variable `NOSTRMASH_RUNTIME_DATABASE_URL` to its connection URL. Keep `DATABASE_URL`
as the migration credential. The four serving containers select the runtime URL when it is set.

Relay registry seeds (worker) are a cold-start floor, not permanent pins. Prefer a small general-purpose list; specialty/directory relays (e.g. `wss://purplepag.es`) should not be seeds. Use admin `manual_policy=pinned` only for rare ops overrides.

```bash
# Worker — bootstrap seeds compete for active slots via admission scoring/caps
RELAY_REGISTRY_SEED_RELAYS=wss://relay.primal.net,wss://nos.lol,wss://relay.damus.io

# Optional: on-demand lookup on local miss (not firehose ingest).
# Event fallback prefers the fastest healthy active/pinned registry relays
# and pads with this static floor (INGESTOR_RELAY_URLS if unset).
# Profile fallback uses a directory list, not note firehoses.
# API_RELAY_FALLBACK_ENABLED=true
# API_RELAY_FALLBACK_URLS=wss://nos.lol,wss://nostr.mom
# API_RELAY_FALLBACK_PROFILE_URLS=wss://purplepag.es
```

Set this when Redis sync is enabled (trust_worker), or optionally on the api
service to cache personalized trust rankings (empty leaves the cache off):

```bash
TRUST_REDIS_URL=<coolify-redis-internal-url>
```

Optional Nostr Watchdog heartbeats. Compose maps these onto `WATCHDOG_URL`
and `WATCHDOG_HMAC_SECRET` inside the matching service only. Leave them unset
to keep heartbeats off. A failed send does not stop ingestion or job processing.
The secrets are the watchdog `HEARTBEAT_KEYS` values for `nostrmash-ingestor`
and `nostrmash-worker` (at least 32 characters). Runtime only.

```bash
INGESTOR_WATCHDOG_URL=https://<watchdog-host>/v1/heartbeats/nostrmash-ingestor
INGESTOR_WATCHDOG_HMAC_SECRET=<nostrmash-ingestor heartbeat secret>
WORKER_WATCHDOG_URL=https://<watchdog-host>/v1/heartbeats/nostrmash-worker
WORKER_WATCHDOG_HMAC_SECRET=<nostrmash-worker heartbeat secret>
```

The worker sends one signed heartbeat every 30 seconds for the process. It
combines progress across enabled claim pools and reports the oldest pool's
claim-loop timestamp. After a claim error, that pool contributes its last
successful claim timestamp. A healthy pool therefore cannot overwrite evidence
that another pool stopped claiming work. A recovery still requires real
worker progress.


Recommended production defaults:

```bash
ENVIRONMENT=production
LOG_LEVEL=info
INGESTOR_MODE=live
INGESTOR_FILTER_GROUP=default_v1
WORKER_CONCURRENCY=4
TRUST_WORKER_CONCURRENCY=2
TRUST_WORKER_CLAIM_BATCH_SIZE=5
TRUST_ENABLE_SCORE_COMPUTE=true
TRUST_ENABLE_REDIS_SYNC=false
# TRUST_ENABLE_NEIGHBORHOODS=false
# TRUST_NEIGHBORHOOD_MAX_MEMBERS=5000
# TRUST_ENABLE_SEED_TELEPORT=false
# Worker: trust-weighted discovery engagement scoring (default off; dedup and
# author self-engagement exclusion always apply)
# TRUST_DISCOVERY_ENGAGEMENT_WEIGHTING=false
# TRUST_DISCOVERY_ENGAGEMENT_UNTRUSTED_WEIGHT=0
```

Build identity is stamped at image build time:

1. `git rev-parse HEAD` when `.git` is in the build context
2. otherwise Coolify's predefined `SOURCE_COMMIT` build-arg (the SHA of
   the commit being deployed)

Do **not** add `APP_VERSION`, `SOURCE_COMMIT`, or `BUILD_TIME` in the
Coolify Environment UI, and do not interpolate them in Compose.
`${APP_VERSION}` in Compose makes Coolify lock the field so you cannot
delete a leftover SHA (that is what showed up as `version=23dcf1ee`).

Coolify injects `--build-arg SOURCE_COMMIT` on Compose builds when
**Inject build args to Dockerfile** is on (the default). If
`build_info` still says `commit=unknown` after a redeploy, also enable
**Include source commit in build** under the application's Advanced
settings — some Coolify versions default that off to preserve the
Docker layer cache.

### Open Ranking provider

The production Compose file enables the public Open Ranking provider. Set
`API_OPEN_RANKING_ENABLED=false` in the application's environment to disable
it on the next deployment. Set `API_OPEN_RANKING_MAX_SCORE_AGE` to match
the trust worker's publication cadence. It defaults to `3h`.

After the published-release deployment completes, match the commit in `/metrics` and check
`GET /.well-known/open-ranking.json` through the public API origin. The
[Open Ranking runbook](operations.md#open-ranking-provider) covers score
checks and rollback.

### Enable relay checks

In the Coolify application's production Environment Variables, set these as
runtime variables. Registry probing uses the existing registry schedule and
checks WebSocket connections and ordinary subscriptions. The NIP-11 fetcher
reads advertised capabilities and access terms.

```dotenv
RELAY_REGISTRY_ENABLED=true
RELAY_REGISTRY_DISCOVERY_ENABLED=true
RELAY_REGISTRY_PROBING_ENABLED=true
RELAY_REGISTRY_NIP11_ENABLED=true
```

Active checks publish signed synthetic events. The worker selects up to 50
endpoints for each of Search, public outbox, and DM from current role adoption
statistics. It ranks by distinct declaring accounts and excludes relays blocked
or drained in the registry. Enabling active probes opts into publishing to
this automatically maintained set.

Generate a dedicated 32-byte hex signing key locally with `openssl rand -hex 32`.
Save it as `RELAY_INTEL_PROBE_SECRET_KEY` in Coolify as a runtime-only secret.
Keep it out of build variables and source control. The API ignores probe
settings. If the key or other probe settings are invalid, the worker logs
`relay_intel_probe_disabled` and continues its ordinary jobs.

```dotenv
RELAY_INTEL_ACTIVE_PROBES=true
RELAY_INTEL_GIFTWRAP_PROBES=true
RELAY_INTEL_PROBE_GLOBAL_PER_HOUR=20
RELAY_INTEL_PROBE_MIN_INTERVAL=24h
```

Save the variables and redeploy the application so Compose recreates the
worker with the new environment. The worker refreshes the target pool every
minute from the latest stored role statistics. The minimum interval and
leases apply within that pool. Active probes cover write acceptance and
retrieval, matching and nonmatching Search queries, gift-wrap acceptance and
retrieval, and anonymous and unrelated authenticated gift-wrap exposure
checks. They record authentication and access outcomes for the operations they
reach. An accepted write can
queue a retrieval follow-up due after one hour. KeyPackage publishing has no
probe fixture and stays unverified. A subscription held by a real account
must be declared separately when optimizing for that account.

Check for `relay_intel_probe_identity_ready` in the worker startup log. Track
`nostrmash_relay_intel_probe_total` by class and outcome. For a known endpoint,
read `GET /api/v1/relays/capabilities?relay_url=…` to see the last conclusive
observations. The indexed, read-only query below shows claims and their results
for one probe host. Allow a full probe cycle for each role after statistics
refresh. Actual coverage depends on the budget, the shortlist, and relay
responses.

```sql
SELECT capability, status, count(*) AS attempts, max(started_at) AS latest
FROM relay_probe_attempts
WHERE host = 'relay-one.example' AND started_at >= now() - interval '48 hours'
GROUP BY capability, status
ORDER BY capability, status;
```

To stop synthetic publication, set both `RELAY_INTEL_ACTIVE_PROBES` and
`RELAY_INTEL_GIFTWRAP_PROBES` to `false` and redeploy. Registry reads and NIP-11
fetches continue on their own schedules.

### Single-server memory budgets

Coolify's **Resource Limits** page on a Docker Compose application is
app-wide and does **not** set per-service caps. For `nostrmash-prod`, put
limits in `docker-compose.coolify.yml` (`mem_limit`) and only use the Coolify
UI Maximum Memory on **standalone** resources (Postgres / Redis).

| Resource | Suggested limit | Where to set |
| --- | --- | --- |
| Postgres (Coolify DB resource) | 14 GiB | DB resource → Resource Limits → Maximum Memory |
| Redis | 2–4 GiB | Redis resource → Maximum Memory + Redis Conf `maxmemory` |
| Meilisearch | 6 GiB | Compose `MEILI_MEM_LIMIT` (default `6g`) |
| api / worker / ingestor | 512 MiB | Compose `NOSTRMASH_SERVICE_MEM_LIMIT` (default `512m`) |
| trust_worker | 256 MiB | Compose `TRUST_WORKER_MEM_LIMIT` (default `256m`) |
| Observability stack | ~576 MiB | See [observability-stack.md](observability-stack.md) |

Also set `API_DATABASE_MAX_CONNS=32` (Compose default) so raised Postgres
`work_mem` cannot multiply into OOM under connection spikes.

On this 30 GiB host the database is about 190 GB, so the planner needs a
larger cache estimate than the stock 12 GB and the heavy trust statements
set `work_mem` themselves. These are stored in the data volume
(`postgresql.auto.conf`), not in a migration, because CI Postgres is small:

```sql
ALTER SYSTEM SET effective_cache_size = '20GB';
ALTER SYSTEM SET max_parallel_workers_per_gather = 4;
ALTER SYSTEM SET track_io_timing = on;
SELECT pg_reload_conf();
```

Weekly host pulse (Phase 5):

```bash
sudo bash scripts/phase5_ops_check.sh
```

Checks rootfs usage, Meili disk, memory caps, search smoke, and dead jobs.

For scraping metrics with Prometheus/Grafana on the same host, see
[observability-stack.md](observability-stack.md).

Trust-bounded ingest (storage bounding) — set on the shared app env or per-service overrides:

```bash
# Required: at least one seed pubkey (hex, comma-separated)
TRUST_SEED_PUBKEYS=<hex_pubkey>

# trust_worker — feeds the ingest gate snapshot
TRUST_GRAPH_SNAPSHOT_REFRESH_INTERVAL=30m
# Partial Meilisearch batches wait this long so one index task covers more
# documents. Full batches still drain immediately.
WORKER_MEILISEARCH_SWEEPER_INTERVAL=5m
TRUST_RUN_INTERVAL=1h

# ingestor — start in shadow, flip to trusted_only after warmup
INGESTOR_TRUST_GATE_MODE=open
INGESTOR_TRUST_GATE_MAX_HOPS=2
INGESTOR_TRUST_GATE_REFRESH_INTERVAL=2m

# worker — raw-event retention (defaults are fine; shown for clarity)
WORKER_RETENTION_ENGAGEMENT_ENABLED=true
WORKER_RETENTION_ENGAGEMENT_MAX_AGE=768h
WORKER_RETENTION_REPLACEABLE_ENABLED=true
WORKER_RETENTION_REPLACEABLE_MIN_AGE=24h
WORKER_RETENTION_DELETION_ENABLED=true
WORKER_RETENTION_DELETION_MAX_AGE=336h
```

See [operations.md#trust-bounded-ingest-rollout](operations.md#trust-bounded-ingest-rollout) for the full rollout checklist.

Trust-worker mode matrix:

1. `TRUST_ENABLE_REDIS_SYNC=true` and `TRUST_ENABLE_SCORE_COMPUTE=true`  
   Runs Redis sync + score compute (Redis required).
2. `TRUST_ENABLE_REDIS_SYNC=false` and `TRUST_ENABLE_SCORE_COMPUTE=true`  
   Runs score compute only in postgres-only mode (Redis optional).
3. `TRUST_ENABLE_REDIS_SYNC=false` and `TRUST_ENABLE_SCORE_COMPUTE=false`  
   Invalid startup configuration.

Optional browser/WebSocket origin control:

```bash
PRIMAL_WS_ALLOWED_ORIGINS=https://<your-frontend-domain>
```

## Metrics and debug endpoints

The Compose file keeps the default internal metrics listeners for background services:

- `ingestor`: `:9090`
- `worker`: `:9090`
- `trust_worker`: `:9090`

Because each service runs in its own container, these do not conflict.

Do not expose debug endpoints publicly. If you enable:

- `WORKER_DEBUG_ADDR`
- `TRUST_WORKER_DEBUG_ADDR`

bind them only to private/local addresses.

These are deployment-level convenience names used by the Compose/Coolify wiring. The binaries themselves consume `DEBUG_ADDR`, which is why [configuration.md](configuration.md) documents `DEBUG_ADDR` rather than the service-prefixed aliases.

## Validation checklist

After deployment:

1. Verify `GET /health`
2. Verify `GET /ready`
3. Verify `GET /metrics`
4. Verify admin endpoints using `ADMIN_BEARER_TOKEN`
5. Check `ingestor` logs for relay connectivity
6. Check `worker` logs for queue polling and job execution
7. Check `trust_worker` logs for mode startup and Postgres connectivity (and Redis connectivity only when Redis sync is enabled)

### Example: first production verification pass

A clean first pass looks like this:

1. Open `GET /health` and `GET /ready` through the public `api` domain.
2. Confirm the `api` container is reachable and the background services are healthy in Coolify.
3. Verify `GET /metrics` on the API surface, then confirm background metrics listeners are reachable internally if you scrape them.
4. Use `ADMIN_BEARER_TOKEN` to open `GET /admin/v1/system`, `GET /admin/v1/relays`, and `GET /admin/v1/jobs`.
5. Check `ingestor` for successful relay connections, `worker` for normal queue polling, and `trust_worker` for successful mode startup (`redis-sync+compute`, `redis-sync-only`, or `postgres-only-compute`).
6. Only then treat the deployment as ready for external traffic or migration cutover.

Expected operator endpoints:

- `GET /admin/v1/system`
- `GET /admin/v1/relays`
- `GET /admin/v1/jobs`
- `GET /admin/v1/trust/runs`

## Notes

- The repo `Dockerfile` defaults to `CMD ["/app/api"]`, which is why a single-app deployment only runs the API.
- This Compose layout overrides the command per service so all production runtime roles are present.
- Migrations run on service startup, so Postgres connectivity problems will usually show up quickly in container logs.
