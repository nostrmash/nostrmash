#!/usr/bin/env bash
set -euo pipefail

test "${GITHUB_ACTIONS:-}" = true
test "${RUNNER_ENVIRONMENT:-}" = github-hosted
source_container=${1:?pass the disposable workflow database container}
[[ $source_container =~ ^[0-9a-f]{64}$ ]]
fixture_image=$(docker inspect -f '{{.Image}}' "$source_container")
[[ $fixture_image =~ ^sha256:[0-9a-f]{64}$ ]]

scratch=$(mktemp -d)
restore=
cleanup() {
    if [[ -n "$restore" ]]; then docker rm -f "$restore" >/dev/null; fi
    rm -f -- "$scratch/fixture.dump"
    rmdir -- "$scratch"
}
trap cleanup EXIT

source_sql=(docker exec -i "$source_container" psql -XqAt -v ON_ERROR_STOP=1 -U nostrmash -d nostrmash)
"${source_sql[@]}" <<'SQL'
BEGIN;
SET LOCAL statement_timeout = '2s';
INSERT INTO historical_effect_scope(epoch,first_day,filter_version,derivation_version,closed_through,authority_from)
SELECT 'hosted-restore', d, 'fixture', 1, d-1, d FROM (SELECT (now() AT TIME ZONE 'UTC')::date-2 AS d) utc;
DO $$
DECLARE d date := (SELECT first_day FROM historical_effect_scope);
BEGIN
    IF NOT historical_open_day(d) THEN RAISE EXCEPTION 'fixture calendar could not open'; END IF;
    IF historical_admit(repeat('1a',32),d,1,repeat('2b',32),'census') <> 'accepted' THEN
        RAISE EXCEPTION 'fixture census event was not admitted';
    END IF;
    IF NOT historical_apply_kind(repeat('1a',32),d,'census') THEN RAISE EXCEPTION 'fixture census effect did not apply'; END IF;
END $$;
COMMIT;
SQL

observe() {
    "$@" <<'SQL'
SELECT (SELECT count(*) FROM schema_migrations_audit),
       (SELECT array_agg(checksum ORDER BY migration_id) FROM schema_migrations_audit),
       (SELECT count(*) FROM events),
       (SELECT id||sig FROM events ORDER BY id LIMIT 1),
       (SELECT count(*) FROM historical_effects),
       (SELECT count(*) FROM historical_kind_members),
       (SELECT count(*) FROM lifecycle_reference_reservations),
       (SELECT active_generation FROM lifecycle_policy_state),
       (SELECT epoch FROM historical_effect_scope),
       (SELECT sum(events) FROM historical_kind_totals),
       (SELECT sum(author_days) FROM historical_kind_totals);
SQL
}
expected=$(observe "${source_sql[@]}")
source_system=$("${source_sql[@]}" -c 'SELECT system_identifier FROM pg_control_system()')
umask 077
docker exec "$source_container" pg_dump -Fc -U nostrmash -d nostrmash > "$scratch/fixture.dump"
restore=$(docker run -d --network none --tmpfs /var/lib/postgresql:rw,size=256m \
    -e POSTGRES_USER=nostrmash -e POSTGRES_PASSWORD=nostrmash -e POSTGRES_DB=nostrmash "$fixture_image")
for attempt in {1..30}; do
    if docker exec "$restore" pg_isready -q -h 127.0.0.1 -U nostrmash -d nostrmash; then break; fi
    sleep 1
done
docker exec "$restore" pg_isready -q -h 127.0.0.1 -U nostrmash -d nostrmash
# The destination can read only the transferred dump. It has no route to the source.
docker exec -i "$restore" pg_restore --exit-on-error --single-transaction -U nostrmash -d nostrmash < "$scratch/fixture.dump"
restored_sql=(docker exec -i "$restore" psql -XqAt -v ON_ERROR_STOP=1 -U nostrmash -d nostrmash)
test "$("${restored_sql[@]}" -c 'SELECT system_identifier FROM pg_control_system()')" != "$source_system"
test "$(observe "${restored_sql[@]}")" = "$expected"
"${restored_sql[@]}" <<'SQL'
BEGIN;
SET LOCAL statement_timeout = '2s';
DO $$
DECLARE d date := (SELECT first_day FROM historical_effect_scope);
BEGIN
    IF historical_admit(repeat('1a',32),d,1,repeat('2b',32),'census') <> 'duplicate' THEN
        RAISE EXCEPTION 'restored source failed to recognize the original exact receipt';
    END IF;
    IF historical_apply_kind(repeat('1a',32),d,'census') THEN
        RAISE EXCEPTION 'restored source applied a historical effect twice';
    END IF;
    IF (SELECT count(*) FROM kind_activity_daily WHERE day=d AND kind=1 AND event_count=1 AND unique_authors=1) <> 1 THEN
        RAISE EXCEPTION 'restored compatibility aggregate differs';
    END IF;
END $$;
ROLLBACK;
SQL
printf 'Isolated storage restore preserved signed events, checksums and historical receipts (%s dump bytes).\n' "$(wc -c < "$scratch/fixture.dump")"
