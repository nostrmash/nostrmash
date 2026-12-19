#!/usr/bin/env bash
set -euo pipefail

test "${GITHUB_ACTIONS:-}" = true
test "${RUNNER_ENVIRONMENT:-}" = github-hosted
source=${1:?pass the disposable PostgreSQL workflow service}
[[ $source =~ ^[0-9a-f]{64}$ ]]
image=$(docker inspect -f '{{.Image}}' "$source")
[[ $image =~ ^sha256:[0-9a-f]{64}$ ]]

scratch=$(mktemp -d)
restore=
capture="lifecycle-foundation-backup-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
cleanup() {
    if [[ -n "$restore" ]]; then docker rm -f "$restore" >/dev/null; fi
    if docker inspect "$capture" >/dev/null 2>&1; then docker rm -f "$capture" >/dev/null; fi
    if mountpoint -q "$scratch"; then sudo umount "$scratch"; fi
    rmdir -- "$scratch"
}
trap cleanup EXIT
sudo mount -t tmpfs -o size=256m,mode=0700 tmpfs "$scratch"

sql() { docker exec -i "$1" psql -XqAt -v ON_ERROR_STOP=1 -U nostrmash -d nostrmash; }
observe() {
    sql "$1" <<'SQL'
SELECT (SELECT array_agg(migration_id||':'||checksum ORDER BY migration_id) FROM schema_migrations_audit),
       (SELECT array_agg(id||':'||sig ORDER BY id) FROM events),
       s.active_generation,
       p.digest||':'||encode(sha256(convert_to(p.effective_policy::text,'UTF8')),'hex')
FROM lifecycle_policy_state s
JOIN lifecycle_policy_generations p ON p.generation=s.proposed_generation
WHERE s.singleton AND s.active_generation=0 AND p.effective_policy->>'version'='2';
SQL
}
expected=$(observe "$source")
test -n "$expected"
sql "$source" <<'SQL'
CREATE ROLE lifecycle_backup_ci LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD 'hosted-fixture-only';
CREATE ROLE lifecycle_restore_reader_ci NOLOGIN;
GRANT SELECT ON lifecycle_policy_state TO lifecycle_restore_reader_ci;
SQL
mounted=(--mount "type=bind,src=$scratch,dst=/backup" --tmpfs /var/lib/postgresql:rw,size=16m)
docker run --rm --name "$capture" --network "container:$source" "${mounted[@]}" \
    -e PGPASSWORD=hosted-fixture-only --entrypoint sh "$image" -ec '
    install -d -m 0700 -o postgres -g postgres /backup/data
    chown postgres:postgres /backup
    runner=gosu
    if command -v su-exec >/dev/null; then runner=su-exec; fi
    exec "$runner" postgres pg_basebackup -h 127.0.0.1 -U lifecycle_backup_ci -D /backup/data \
        --no-password --format=plain --wal-method=stream --no-slot --checkpoint=fast --manifest-checksums=SHA256'
printf 'SELECT count(*) FROM pg_replication_slots;\n' | sql "$source" | grep -Fx 0
docker run --rm --network none "${mounted[@]}" --entrypoint pg_verifybackup "$image" /backup/data
restore=$(docker run -d --network none "${mounted[@]}" -e PGDATA=/backup/data "$image" postgres -c 'listen_addresses=' -c archive_mode=off)
for attempt in {1..30}; do
    if docker exec "$restore" pg_isready -q -U nostrmash -d nostrmash; then break; fi
    sleep 1
done
docker exec "$restore" pg_isready -q -U nostrmash -d nostrmash
test "$(observe "$restore")" = "$expected"
printf '%s\n' "SELECT NOT pg_is_in_recovery(),
    has_table_privilege('lifecycle_restore_reader_ci','lifecycle_policy_state','SELECT'),
    NOT has_table_privilege('lifecycle_restore_reader_ci','lifecycle_policy_state','UPDATE');" | sql "$restore" | grep -Fx 't|t|t'
printf 'Verified isolated physical restore, exact checksums, signed rows and Legacy proposal custody (%s allocated bytes).\n' \
    "$(sudo du -sB1 "$scratch" | cut -f 1)"
