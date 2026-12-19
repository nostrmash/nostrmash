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
archive_limit=900000000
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
  --reserve 2000000000 --archive-limit "$archive_limit" --pool-limit 2000000000 --funding "$((logical + archive_limit))"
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
