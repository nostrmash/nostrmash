#!/usr/bin/env bash
# Run from a detached checkout with the H migration. This uses fresh local
# PostgreSQL clusters and synthetic data over private Unix sockets.
set -euo pipefail
pgbin=${NOSTRMASH_TEST_PG_BIN_DIR:-$(pg_config --bindir)}
psql=${NOSTRMASH_TEST_PSQL:-$pgbin/psql}
root=$(mktemp -d "${TMPDIR:-/tmp}/nm-h-restore.XXXXXX")
source="$root/source"
backup="$root/restore"
mkdir "$root/s1" "$root/s2"
finish() {
  for data in "$source" "$backup"; do
    if [[ -f "$data/postmaster.pid" ]]; then "$pgbin/pg_ctl" -D "$data" -m fast -w stop >/dev/null; fi
  done
}
cleanup() {
  finish
  rm -rf -- "$root"
}
trap cleanup EXIT
"$pgbin/initdb" -D "$source" --no-locale -U nostrmash -A trust --wal-segsize=1 > "$root/init.log"
"$pgbin/pg_ctl" -D "$source" -o "-h '' -p 54905 -k $root/s1" -l "$root/source.log" -w start >/dev/null
DATABASE_URL="postgres://nostrmash@/postgres?host=$root/s1&port=54905&sslmode=disable" APP_VERSION=h-synthetic-fixture go run ./cmd/migrate > "$root/migrate.log" 2>&1 || { tail -20 "$root/migrate.log"; exit 1; }
"$psql" -XAt -v ON_ERROR_STOP=1 -h "$root/s1" -p 54905 -U nostrmash postgres <<'SQL'
BEGIN;
SET LOCAL TIME ZONE 'UTC';
INSERT INTO historical_effect_scope(epoch,first_day,filter_version,derivation_version,authority_from,closed_through,prune_sealed)
 VALUES ('restoration-fixture',current_date-40,'synthetic',1,current_date-40,current_date-41,true);
INSERT INTO historical_effect_days(day,epoch,authoritative)
 VALUES (current_date-40,'restoration-fixture',true),(current_date-34,'restoration-fixture',true);
INSERT INTO historical_effects(event_key,day,kind,author,stored_at)
 VALUES(historical_exact_key(repeat('a',64)),current_date-40,0,repeat('b',64),clock_timestamp());
DO $$ BEGIN
 IF historical_seal_next()<>'pending' THEN RAISE EXCEPTION 'missing pending fence'; END IF;
 IF NOT historical_apply_kind(repeat('a',64),current_date-40,'stored') THEN RAISE EXCEPTION 'kind apply failed'; END IF;
 IF NOT historical_apply_attributes(repeat('a',64),current_date-40,1,'fixture','',false,false) THEN RAISE EXCEPTION 'attributes apply failed'; END IF;
 IF historical_seal_next()<>'sealed' THEN RAISE EXCEPTION 'seal failed'; END IF;
 PERFORM historical_prune_sealed(current_date-40,4);
 IF historical_admit(repeat('c',64),current_date-34,0,repeat('d',64),'stored')<>'accepted' THEN RAISE EXCEPTION 'open admission failed'; END IF;
END $$;
COMMIT;
SQL
"$pgbin/pg_ctl" -D "$source" -m fast -w stop >/dev/null
cp -R "$source" "$backup"
"$pgbin/pg_ctl" -D "$backup" -o "-h '' -p 54906 -k $root/s2" -l "$root/restore.log" -w start >/dev/null
"$psql" -XAt -v ON_ERROR_STOP=1 -h "$root/s2" -p 54906 -U nostrmash postgres <<'SQL'
BEGIN;
SET LOCAL TIME ZONE 'UTC';
DO $$ BEGIN
 IF (SELECT closed_through FROM historical_effect_scope)<>current_date-40 THEN RAISE EXCEPTION 'frontier mismatch'; END IF;
 IF (SELECT observed_count FROM historical_effect_days WHERE day=current_date-40)<>1 THEN RAISE EXCEPTION 'retained count mismatch'; END IF;
 IF (SELECT partial_reason FROM historical_effect_days WHERE day=current_date-40)<>'unverified_admission_scope' THEN RAISE EXCEPTION 'restored false coverage'; END IF;
 IF EXISTS(SELECT FROM historical_effects WHERE day=current_date-40) THEN RAISE EXCEPTION 'sealed effect not retired'; END IF;
 IF historical_admit(repeat('a',64),current_date-40,0,repeat('b',64),'census')<>'late' THEN RAISE EXCEPTION 'admitted sealed evidence'; END IF;
 IF historical_admit(repeat('e',64),current_date-40,0,repeat('b',64),'stored')<>'late' THEN RAISE EXCEPTION 'admitted first sighting to sealed day'; END IF;
 IF NOT historical_apply_kind(repeat('c',64),current_date-34,'stored') THEN RAISE EXCEPTION 'open resume failed'; END IF;
 IF historical_apply_kind(repeat('c',64),current_date-34,'stored') THEN RAISE EXCEPTION 'duplicate application'; END IF;
 IF NOT historical_apply_attributes(repeat('c',64),current_date-34,1,'fixture','',false,false) THEN RAISE EXCEPTION 'open attributes resume failed'; END IF;
 IF (SELECT sum(events) FROM historical_kind_totals)<>2 THEN RAISE EXCEPTION 'final stock mismatch'; END IF;
END $$;
ROLLBACK;
SQL
du -sm "$source" "$backup"
printf '%s\n' 'Restored sealed frontier and resumed accepted open obligations exactly once.'
