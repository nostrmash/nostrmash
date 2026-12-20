#!/usr/bin/env bash
set -euo pipefail

test "${GITHUB_ACTIONS:-}" = true
test "${RUNNER_ENVIRONMENT:-}" = github-hosted
source_container=${1:?pass the disposable workflow database container}
[[ $source_container =~ ^[0-9a-f]{64}$ ]]
expected_generation=${LIFECYCLE_RESTORE_EXPECTED_GENERATION:-0}
[[ $expected_generation =~ ^[0-9]+$ ]]
fixture_image=$(docker inspect -f '{{.Image}}' "$source_container")
[[ $fixture_image =~ ^sha256:[0-9a-f]{64}$ ]]

scratch=$(mktemp -d)
restore=
capture="nm-h-physical-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
cleanup() {
    if [[ -n "$restore" ]]; then docker rm -f "$restore" >/dev/null; fi
    if docker inspect "$capture" >/dev/null 2>&1; then docker rm -f "$capture" >/dev/null; fi
    if mountpoint -q "$scratch/physical"; then sudo umount "$scratch/physical"; fi
    rmdir -- "$scratch/physical"
    rm -f -- "$scratch/fixture.dump"
    rmdir -- "$scratch"
}
mkdir -- "$scratch/physical"
trap cleanup EXIT

source_sql=(docker exec -i "$source_container" psql -XqAt -v ON_ERROR_STOP=1 -U nostrmash -d nostrmash)
"${source_sql[@]}" -v expected_generation="$expected_generation" <<'SQL'
BEGIN;
SET LOCAL statement_timeout = '2s';
SELECT set_config('nostrmash.expected_fixture_generation', :'expected_generation', true);
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM events WHERE length(sig)=128 AND jsonb_typeof(raw_json)='object') THEN
        RAISE EXCEPTION 'fixture must contain signed sources before recovery';
    END IF;
    IF NOT EXISTS (SELECT FROM lifecycle_policy_state s JOIN lifecycle_policy_generations p
         ON p.generation=s.proposed_generation
         WHERE s.active_generation=current_setting('nostrmash.expected_fixture_generation')::bigint
           AND (s.active_generation=0 OR (s.active_generation=p.generation AND s.active_digest=p.digest))
           AND p.effective_policy->>'version'='2') THEN
        RAISE EXCEPTION 'fixture is missing the expected durable current-state authority';
    END IF;
END $$;
COMMIT;
SQL

observe() {
    "$@" <<'SQL'
SELECT (SELECT count(*) FROM schema_migrations_audit),
       (SELECT array_agg(checksum ORDER BY migration_id) FROM schema_migrations_audit),
       (SELECT count(*) FROM events),
       (SELECT id||sig FROM events ORDER BY id LIMIT 1),
       (SELECT count(*) FROM lifecycle_reference_reservations),
       (SELECT active_generation||':'||coalesce(active_digest,'')||':'||canonical_closed_before FROM lifecycle_policy_state),
       (SELECT p.digest||':'||encode(sha256(convert_to(p.effective_policy::text,'UTF8')),'hex') FROM lifecycle_policy_state s
        JOIN lifecycle_policy_generations p ON p.generation=s.proposed_generation),
       (SELECT array_agg(relay_url||':'||filter_group||':'||coalesce(last_event_id,'') ORDER BY relay_url,filter_group) FROM ingest_checkpoints),
       (SELECT array_agg(tgrelid::regclass::text ORDER BY tgrelid::regclass::text) FROM pg_trigger
          WHERE tgname='lifecycle_write_barrier' AND tgenabled='O');
SQL
}
expected=$(observe "${source_sql[@]}")
source_system=$("${source_sql[@]}" -c 'SELECT system_identifier FROM pg_control_system()')
runtime_role=$("${source_sql[@]}" -c "SELECT EXISTS (SELECT FROM pg_roles WHERE rolname='nostrmash_runtime')")
umask 077
docker exec "$source_container" pg_dump -Fc -U nostrmash -d nostrmash > "$scratch/fixture.dump"
restore=$(docker run -d --network none --tmpfs /var/lib/postgresql:rw,size=256m \
    -e POSTGRES_USER=nostrmash -e POSTGRES_PASSWORD=nostrmash -e POSTGRES_DB=nostrmash "$fixture_image")
for attempt in {1..30}; do
    if docker exec "$restore" pg_isready -q -h 127.0.0.1 -U nostrmash -d nostrmash; then break; fi
    sleep 1
done
docker exec "$restore" pg_isready -q -h 127.0.0.1 -U nostrmash -d nostrmash
if [[ $runtime_role = t ]]; then
    docker exec "$restore" psql -XqAt -v ON_ERROR_STOP=1 -U nostrmash -d nostrmash -c \
        'CREATE ROLE nostrmash_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT CONNECTION LIMIT 80'
fi
# The destination can read only the transferred dump. It has no route to the source.
docker exec -i "$restore" pg_restore --exit-on-error --single-transaction -U nostrmash -d nostrmash < "$scratch/fixture.dump"
restored_sql=(docker exec -i "$restore" psql -XqAt -v ON_ERROR_STOP=1 -U nostrmash -d nostrmash)
test "$("${restored_sql[@]}" -c 'SELECT system_identifier FROM pg_control_system()')" != "$source_system"
test "$(observe "${restored_sql[@]}")" = "$expected"
verify_runtime() {
    if [[ $runtime_role = t ]]; then
        test "$("$@" -c "SET ROLE nostrmash_runtime; SELECT generation FROM lifecycle_claim_canonical_write()")" = "$expected_generation"
        test "$("$@" -c "SELECT has_table_privilege('nostrmash_runtime','lifecycle_policy_state','UPDATE')")" = f
    fi
}
verify_runtime "${restored_sql[@]}"
printf 'Isolated storage restore preserved signed events, migration checksums and relay checkpoints (%s dump bytes).\n' "$(wc -c < "$scratch/fixture.dump")"
docker rm -f "$restore" >/dev/null
restore=

# A plain physical backup can be verified and booted in place. The fixture
# exercises the complete manifest/WAL chain without a second data copy.
sudo mount -t tmpfs -o size=256m,mode=0700 tmpfs "$scratch/physical"
"${source_sql[@]}" <<'SQL'
CREATE ROLE minimum_backup_ci LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD 'hosted-fixture-only';
CREATE ROLE minimum_reader_ci NOLOGIN;
GRANT SELECT ON kind_activity_daily TO minimum_reader_ci;
SQL
physical=(--mount "type=bind,src=$scratch/physical,dst=/backup" --tmpfs /var/lib/postgresql:rw,size=16m)
docker run --rm --name "$capture" --network "container:$source_container" "${physical[@]}" \
    -e PGPASSWORD=hosted-fixture-only --entrypoint sh "$fixture_image" -ec '
    install -d -m 0700 -o postgres -g postgres /backup/data
    chown postgres:postgres /backup
    runner=gosu
    if command -v su-exec >/dev/null; then runner=su-exec; fi
    exec "$runner" postgres pg_basebackup -h 127.0.0.1 -U minimum_backup_ci -D /backup/data \
        --no-password --format=plain --wal-method=stream --no-slot --checkpoint=fast --manifest-checksums=SHA256'
test "$("${source_sql[@]}" -c 'SELECT count(*) FROM pg_replication_slots')" = 0
docker run --rm --network none "${physical[@]}" --entrypoint pg_verifybackup "$fixture_image" /backup/data
before_boot=$(sudo du -sB1 "$scratch/physical" | cut -f 1)
restore=$(docker run -d --network none "${physical[@]}" -e PGDATA=/backup/data "$fixture_image" \
    postgres -c "listen_addresses=" -c archive_mode=off)
for attempt in {1..30}; do
    if docker exec "$restore" pg_isready -q -U nostrmash -d nostrmash; then break; fi
    sleep 1
done
docker exec "$restore" pg_isready -q -U nostrmash -d nostrmash
restored_sql=(docker exec -i "$restore" psql -XqAt -v ON_ERROR_STOP=1 -U nostrmash -d nostrmash)
test "$("${restored_sql[@]}" -c 'SELECT system_identifier FROM pg_control_system()')" = "$source_system"
test "$("${restored_sql[@]}" -c 'SELECT pg_is_in_recovery()')" = f
test "$(observe "${restored_sql[@]}")" = "$expected"
acl_sql="SELECT has_table_privilege('minimum_reader_ci','kind_activity_daily','SELECT'), has_table_privilege('minimum_reader_ci','kind_activity_daily','INSERT')"
test "$("${restored_sql[@]}" -c "$acl_sql")" = 't|f'
verify_runtime "${restored_sql[@]}"
printf 'Network-isolated physical restore verified manifest, WAL, reader ACL, relay checkpoints and active barriers (%s bytes before boot, %s after).\n' \
    "$before_boot" "$(sudo du -sB1 "$scratch/physical" | cut -f 1)"
