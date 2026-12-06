#!/usr/bin/env bash
# Run a frontend test command against a disposable database and the real Go API.
set -euo pipefail

if [[ ${1:-} != -- || $# -lt 2 ]]; then
  echo "Usage: $0 -- command [arguments...]"
  exit 2
fi
shift

root="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
revision="$(git -C "$root" rev-parse HEAD)"
if [[ -n ${RELAY_MANAGER_BACKEND_REVISION:-} && $revision != "$RELAY_MANAGER_BACKEND_REVISION" ]]; then
  echo "Relay Manager fixture requires backend $RELAY_MANAGER_BACKEND_REVISION, checked out $revision" >&2
  exit 2
fi
if [[ -n $(git -C "$root" status --porcelain --untracked-files=no) ]]; then
  echo "Run the fixture from a clean backend revision so the tested SHA matches the API binary." >&2
  exit 2
fi

port="${RELAY_MANAGER_HTTP_PORT:-39627}"
if [[ ! $port =~ ^[1-9][0-9]{3,4}$ ]] || (( port < 1024 || port > 65535 )); then
  echo "RELAY_MANAGER_HTTP_PORT must be a port between 1024 and 65535." >&2
  exit 2
fi
backend="http://127.0.0.1:$port"
if curl --noproxy '*' -s --max-time 1 -o /dev/null "$backend/health"; then
  echo "Local port $port already has an HTTP listener. Choose RELAY_MANAGER_HTTP_PORT." >&2
  exit 2
fi

scratch="$(mktemp -d)"
container=""
api_pid=""
cleanup() {
  local status=$?
  trap - EXIT
  if [[ $status != 0 && -f $scratch/api.log ]]; then
    tail -40 "$scratch/api.log" >&2
  fi
  if [[ -n $api_pid ]]; then
    kill "$api_pid" 2>/dev/null || true
    wait "$api_pid" 2>/dev/null || true
  fi
  if [[ -n $container ]]; then
    docker rm -f "$container" >/dev/null 2>&1 || true
  fi
  rm -rf "$scratch"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

container="$(docker run --rm --detach -p 127.0.0.1::5432 \
  -e POSTGRES_USER=relay_manager_fixture -e POSTGRES_PASSWORD=fixture-only \
  -e POSTGRES_DB=relay_manager_fixture postgres:18)"
db_address="$(docker port "$container" 5432/tcp)"
if [[ ! $db_address =~ ^127\.0\.0\.1:[0-9]+$ ]]; then
  echo "Expected a loopback PostgreSQL port from the disposable container." >&2
  exit 1
fi
for ((i = 0; i < 60; i++)); do
  if docker exec "$container" pg_isready -h 127.0.0.1 -U relay_manager_fixture -d relay_manager_fixture >/dev/null; then
    break
  fi
  sleep 1
done
if (( i == 60 )); then
  docker logs "$container" >&2
  exit 1
fi

(
  cd "$root"
  go build -ldflags "-X main.buildCommit=$revision" -o "$scratch/" ./cmd/migrate ./cmd/api ./scripts/relay_manager_fixture
)
fixture_db="postgres://relay_manager_fixture:fixture-only@$db_address/relay_manager_fixture?sslmode=disable"
# A sterile environment keeps production endpoints, tokens and services out of
# this test API. The verifier alone may make the test's loopback relay reads.
env -i "PATH=$PATH" "DATABASE_URL=$fixture_db" "$scratch/migrate"
env -i "PATH=$PATH" "DATABASE_URL=$fixture_db" "$scratch/relay_manager_fixture" "$scratch/accounts.json"
env -i "PATH=$PATH" "DATABASE_URL=$fixture_db" "HTTP_ADDR=127.0.0.1:$port" \
  MIGRATE_ON_BOOT=false RELAY_INTEL_ENABLED=true RELAY_INTEL_ALLOW_PRIVATE_NETWORK=true \
  RELAY_INTEL_ACTIVE_PROBES=false RELAY_INTEL_GIFTWRAP_PROBES=false \
  "$scratch/api" >"$scratch/api.log" 2>&1 &
api_pid=$!
for ((i = 0; i < 60; i++)); do
  if ! kill -0 "$api_pid" 2>/dev/null; then
    exit 1
  fi
  if curl --noproxy '*' -fsS --max-time 1 "$backend/ready" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
if (( i == 60 )); then
  echo "The isolated Go API did not become ready." >&2
  exit 1
fi

export PLAYWRIGHT_API_BASE_URL="$backend"
export RELAY_MANAGER_REAL_VERIFIER="$backend"
export RELAY_MANAGER_REAL_FIXTURES="$scratch/accounts.json"
export RELAY_MANAGER_BACKEND_COMMIT="$revision"
printf 'Relay Manager integration backend %s at %s\n' "$revision" "$backend"
"$@"
