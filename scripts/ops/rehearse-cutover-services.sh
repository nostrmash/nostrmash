#!/usr/bin/env bash
# Start real application processes only against a fresh synthetic CI restore.
set -euo pipefail

if [[ "${GITHUB_ACTIONS:-}" != "true" ||
      "${RUNNER_ENVIRONMENT:-}" != "github-hosted" ||
      "${TEST_DATABASE_URL:-}" != "postgres://nostrmash:nostrmash@localhost:5432/nostrmash?sslmode=disable" ||
      "${TEST_REDIS_URL:-}" != "redis://localhost:6379/0" ||
      "${TEST_MEILI_URL:-}" != "http://localhost:7700" ||
      ! "${CUTOVER_POSTGRES_CONTAINER:-}" =~ ^[0-9a-f]{64}$ ||
      ! "${CUTOVER_REDIS_CONTAINER:-}" =~ ^[0-9a-f]{64}$ ]]; then
  echo "Use only the dedicated ephemeral hosted services." >&2
  exit 1
fi

export DATABASE_URL="postgres://nostrmash:nostrmash@localhost:5432/postgres?sslmode=disable"
export TEST_DATABASE_URL="$DATABASE_URL"
export ENVIRONMENT="development" MIGRATE_ON_BOOT="false"
export HTTP_ADDR="127.0.0.1:18080" GOMAXPROCS=2 DATABASE_MAX_CONNS=8
export TRUST_REDIS_URL="$TEST_REDIS_URL" TRUST_REDIS_KEY_PREFIX="nm-rehearsal-fresh"
export TRUST_ENABLE_REDIS_SYNC=true TRUST_ENABLE_SCORE_COMPUTE=false TRUST_ENABLE_QUALIFIED_AUDIENCE_SHADOW=false
export WORKER_CONCURRENCY=1 WORKER_LIVE_CONCURRENCY=1 WORKER_BACKFILL_CONCURRENCY=1
export API_RELAY_FALLBACK_ENABLED=false RELAY_REGISTRY_ENABLED=false INGESTOR_CONTACT_CRAWL_ENABLED=false
export MEILI_ENABLED=true MEILI_URL="$TEST_MEILI_URL" MEILI_MASTER_KEY="${TEST_MEILI_MASTER_KEY:?synthetic local Meilisearch key}"
export RUN_DISPOSABLE_BOOTSTRAP_REHEARSAL=1 RUN_COLOCATED_CUTOVER=1
export CUTOVER_OBSERVER_SCRIPT="$PWD/scripts/ops/observe-ingest-bootstrap.py"
old_key="nm-rehearsal-old:trust:active_snapshot"
scratch="$(mktemp -d)"
pids=()

fixture_redis() {
  docker exec "$CUTOVER_REDIS_CONTAINER" redis-cli "$@"
}

cleanup() {
  local result="$1"
  trap - EXIT
  if [[ "$result" != 0 ]]; then
    for log in "$scratch"/*.log; do
      [[ ! -f "$log" ]] || tail -50 "$log" >&2
    done
  fi
  for pid in "${pids[@]}"; do
    kill -TERM "$pid" 2>/dev/null || true
  done
  for i in {1..20}; do
    [[ -n "$(jobs -pr)" ]] || break
    sleep .1
  done
  for pid in "${pids[@]}"; do
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  fixture_redis del "$old_key" >/dev/null || true
  rm -rf -- "$scratch"
  exit "$result"
}
trap 'cleanup $?' EXIT

go build -o "$scratch/" ./cmd/api ./cmd/worker ./cmd/trust_worker
[[ "$(psql "$DATABASE_URL" -XAtq -c "SELECT count(*) FROM qualified_audience_publication WHERE phase='disabled' AND invalidated")" == 1 ]]
fixture_redis set "$old_key" synthetic-previous-epoch EX 180 >/dev/null

start=$SECONDS
METRICS_ADDR="127.0.0.1:19091" "$scratch/api" >"$scratch/api.log" 2>&1 &
pids+=("$!")
for i in {1..100}; do
  if curl -fsS --max-time 1 http://127.0.0.1:18080/ready >/dev/null; then
    break
  fi
  sleep .1
done
curl -fsS --max-time 2 http://127.0.0.1:18080/api/v1/search/notes?q=absent-from-fresh-release >"$scratch/cold-search.json"
python3 - "$scratch/cold-search.json" <<'PY'
import json
from pathlib import Path
import sys
doc = json.loads(Path(sys.argv[1]).read_text())
assert doc["notes"] == [], doc
PY
printf -v missing_event '%064d' 7
for route in api/v1 primal/v1; do
  status="$(curl -sS --max-time 2 -o /dev/null -w '%{http_code}' "http://127.0.0.1:18080/$route/events/$missing_event")"
  [[ "$status" == 404 ]]
done
echo "Assembled API readiness, empty search and missing note checks elapsed $((SECONDS-start)) seconds."
if [[ -n "${CUTOVER_EXPLORER_DIR:-}" ]]; then
  start=$SECONDS
  (
    cd "$CUTOVER_EXPLORER_DIR"
    export PLAYWRIGHT_API_BASE_URL=http://127.0.0.1:18080
    pnpm exec playwright test e2e/cutover-backend.spec.ts --grep 'truthful cold search'
  )
  echo "Rendered Explorer empty-search verification elapsed $((SECONDS-start)) seconds."
fi

start=$SECONDS
METRICS_ADDR="127.0.0.1:19092" "$scratch/trust_worker" >"$scratch/trust_worker.log" 2>&1 &
pids+=("$!")
for i in {1..50}; do
  if [[ "$(psql "$DATABASE_URL" -XAtq -c 'SELECT count(*) FROM trust_graph_snapshot WHERE is_seed AND min_hops=0')" == 1 ]]; then
    break
  fi
  sleep .1
done
[[ "$(psql "$DATABASE_URL" -XAtq -c 'SELECT count(*) FROM trust_graph_snapshot WHERE is_seed AND min_hops=0')" == 1 ]]
METRICS_ADDR="127.0.0.1:19093" "$scratch/worker" >"$scratch/worker.log" 2>&1 &
pids+=("$!")
go test ./internal/ingestor/runtime -run '^TestDisposableBootstrapRehearsal$' -count=1 -v -timeout=90s
echo "Seed publication, bounded intake, worker drain and serving API recovery elapsed $((SECONDS-start)) seconds."

if [[ -n "${CUTOVER_EXPLORER_DIR:-}" ]]; then
  start=$SECONDS
  event_id="$(psql "$DATABASE_URL" -XAtq -c 'SELECT id FROM events WHERE kind=1')"
  [[ "$event_id" =~ ^[0-9a-f]{64}$ ]]
  (
    cd "$CUTOVER_EXPLORER_DIR"
    export CUTOVER_REHEARSAL_EVENT_ID="$event_id" PLAYWRIGHT_API_BASE_URL=http://127.0.0.1:18080
    pnpm exec playwright test e2e/cutover-backend.spec.ts --grep 'after search recovery'
  )
  echo "Rendered Explorer search recovery verification elapsed $((SECONDS-start)) seconds."
fi

[[ "$(fixture_redis --raw get "$old_key")" == synthetic-previous-epoch ]]
[[ "$(fixture_redis --raw exists "${TRUST_REDIS_KEY_PREFIX}:trust:active_snapshot")" == 0 ]]
for i in "${!pids[@]}"; do
  [[ -r "/proc/${pids[i]}/status" ]] || continue
  awk '/^Name:|^VmHWM:|^VmRSS:/{print "rehearsal", $0}' "/proc/${pids[i]}/status"
done
