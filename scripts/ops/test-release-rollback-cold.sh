#!/usr/bin/env bash
# Hosted fixture only. The Compose project, roles and Postgres data are disposable.
set -euo pipefail
if [[ ${GITHUB_ACTIONS:-} != true || ${RUNNER_ENVIRONMENT:-} != github-hosted ]]; then
  printf 'Cold rollback fixture requires a disposable GitHub-hosted runner\n' >&2
  exit 1
fi

scratch=$(mktemp -d)
project="nm-rollback-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
source=$(git rev-parse HEAD)
schema=$(find migrations -name '[0-9][0-9][0-9][0-9][0-9][0-9]_*.sql' | LC_ALL=C sort | tail -1)
app=$(docker image inspect --format '{{.Id}}' nostrmash:rollback-fixture)
edge=$(docker image inspect --format '{{.Id}}' nostrmash-edge:rollback-fixture)
logical=$(docker image inspect --format '{{.Size}}' "$app" "$edge" | awk '{sum += $1} END {printf "%.0f\n", sum}')
# Use the release procedure's existing per-archive envelope. The incumbent
# production pair already occupies more than the old 600 MB fixture limit.
archive_limit=620000000
printf 'Cold fixture image bytes=%s and archive envelope=%s\n' "$logical" "$archive_limit"
export COMPOSE_PROJECT_NAME=$project
umask 077
mkdir "$scratch/archives"
trap 'docker compose -f "$scratch/fixture.yml" down --volumes' EXIT

cat > "$scratch/fixture.yml" <<'YAML'
services:
  postgres:
    image: postgres:18-alpine
    environment:
      POSTGRES_USER: fixture
      POSTGRES_PASSWORD: local-fixture-only
      POSTGRES_DB: fixture
    healthcheck:
      test: [CMD, pg_isready, -U, fixture]
      interval: 2s
  migrate:
    image: nostrmash:rollback-fixture
    command: [/app/migrate]
    environment: &runtime
      DATABASE_URL: postgres://fixture:local-fixture-only@postgres:5432/fixture?sslmode=disable
      HTTP_ADDR: ':8080'
      MEILI_ENABLED: 'false'
      MIGRATE_ON_BOOT: 'false'
      ROLLBACK_LITERAL: '$${fixture_missing}:$$second'
    depends_on:
      postgres:
        condition: service_healthy
  api:
    image: nostrmash:rollback-fixture
    environment: *runtime
    depends_on:
      migrate:
        condition: service_completed_successfully
    healthcheck:
      test: [CMD, wget, -qO-, 'http://127.0.0.1:8080/health']
      interval: 2s
      retries: 20
  edge:
    image: nostrmash-edge:rollback-fixture
    depends_on:
      api:
        condition: service_healthy
    healthcheck:
      test: [CMD, wget, -qO-, 'http://127.0.0.1:8080/health']
      interval: 2s
      retries: 20
  ingestor:
    image: nostrmash:rollback-fixture
    command: [/app/ingestor]
    profiles: [writers]
  worker:
    image: nostrmash:rollback-fixture
    command: [/app/worker]
    profiles: [writers]
  trust_worker:
    image: nostrmash:rollback-fixture
    command: [/app/trust_worker]
    profiles: [writers]
YAML

docker compose -f "$scratch/fixture.yml" --profile writers config --format json > "$scratch/resolved.json"
python3 scripts/ops/release-rollback.py capture "$scratch/archives" \
  --source "$source" --schema "$schema" --app "$app" --edge "$edge" --compose "$scratch/resolved.json" \
  --reserve 2000000000 --archive-limit "$archive_limit" --pool-limit 10000000000 --funding 3500000000
docker image rm nostrmash:rollback-fixture nostrmash-edge:rollback-fixture
for image in "$app" "$edge"; do
  if docker image inspect "$image" >/dev/null 2>&1; then
    docker image rm "$image"
  fi
  if docker image inspect "$image" >/dev/null 2>&1; then
    printf 'Cold fixture still has an image-store copy\n' >&2
    exit 1
  fi
done

# Disposable mixed-version recovery. Keep the same database throughout.
compose() { docker compose -f "$scratch/fixture.yml" "$@"; }
query() { compose exec -T postgres psql -v ON_ERROR_STOP=1 -XAtq -U fixture -d fixture "$@"; }
compose up -d --wait postgres
opts=(--network "${project}_default" -e DATABASE_URL=postgres://fixture:local-fixture-only@postgres:5432/fixture -e MIGRATE_ON_BOOT=false -e MEILI_ENABLED=false -e HTTP_ADDR=:8080)
docker run --rm "${opts[@]}" nostrmash:before /app/migrate
test "$(query -c 'SELECT max(migration_id) FROM schema_migrations_audit')" = migrations/000185_lifecycle_canonical_write_authority.sql
query <<'SQL'
INSERT INTO replaceable_event_purge(event_id,created_at,crawl_retire_wal_bytes,crawl_retire_reserved_at)
 SELECT lpad(to_hex(i),64,'0'),i,33554432,now() FROM generate_series(1,7) i;
INSERT INTO contact_list_crawl(pubkey,hop,next_eligible_at) VALUES(repeat('c',64),1,now());
SQL
docker run --rm "${opts[@]}" nostrmash:target /app/migrate
test "$(query -c 'SELECT migration_id FROM schema_migrations_audit ORDER BY migration_id DESC LIMIT 1')" = "$schema"
query -c 'DELETE FROM replaceable_event_purge WHERE created_at<=7'
if [[ $schema == migrations/000187* ]]; then
  query -c "UPDATE contact_list_crawl SET deferred_id=repeat('a',64),deferred_created_at=11 WHERE pubkey=repeat('c',64)"
fi
docker run --name new-api -d "${opts[@]}" nostrmash:target
for i in {1..60};do
  if docker exec new-api wget -qO- http://127.0.0.1:8080/ready;then break;fi
  sleep 2
done
docker exec new-api wget -qO- http://127.0.0.1:8080/ready
docker stop new-api
docker rm new-api

python3 scripts/ops/release-rollback.py verify "$scratch/archives/$source" \
  --source "$source" --schema "$schema" --restore-compose "$scratch/restore.json"
docker load --input "$scratch/archives/$source/images.tar.gz"
test "$(docker image inspect --format '{{.Id}}' "$app")" = "$app"
test "$(docker image inspect --format '{{.Id}}' "$edge")" = "$edge"
docker compose -f "$scratch/restore.json" up -d --wait --wait-timeout 160 edge
docker compose -f "$scratch/restore.json" exec -T api wget -qO- http://127.0.0.1:8080/ready
docker compose -f "$scratch/restore.json" exec -T edge wget -qO- http://127.0.0.1:8080/health
if [[ $(docker compose -f "$scratch/restore.json" exec -T api printenv ROLLBACK_LITERAL) != '${fixture_missing}:$second' ]]; then
  printf 'Restored environment changed the fixture literal\n' >&2
  exit 1
fi
test "$(docker compose -f "$scratch/restore.json" exec -T postgres psql -XAt -U fixture -d fixture \
  -c 'SELECT migration_id FROM schema_migrations_audit ORDER BY migration_id DESC LIMIT 1')" = "$schema"
test "$(query -c 'SELECT sum(crawl_retire_wal_bytes) FROM replaceable_event_purge WHERE crawl_retire_spent_at IS NULL')" = 234881024
test "$(query -c "SELECT hop FROM contact_list_crawl WHERE pubkey=repeat('c',64)")" = 1
if [[ $schema == migrations/000187* ]]; then
  test "$(query -c "SELECT deferred_created_at FROM contact_list_crawl WHERE deferred_id=repeat('a',64)")" = 11
fi
test "$schema" = migrations/000186_preserve_crawl_reservations.sql
digest=$(sha256sum "$schema" | cut -d' ' -f1)
test "$(query -c "SELECT checksum FROM schema_migrations_audit WHERE migration_id='$schema'")" = "$digest"
test "$(query -c "SELECT count(*) FROM pg_trigger WHERE tgrelid='replaceable_event_purge'::regclass AND tgname='preserve_crawl_reservation' AND tgenabled='O'")" = 1
test "$(query -c "SELECT count(*) FROM replaceable_event_purge WHERE crawl_retire_wal_bytes=33554432 AND crawl_retire_spent_at IS NULL AND crawl_retire_attempts=0 AND NOT crawl_retire_oversized")" = 7
echo "Recovered $schema with 7 unspent obligations and frontier on exact fallback $source"
