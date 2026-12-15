package dbmigrate_test

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

// Small deterministic allocation and warm lookup probe. The migrated tables
// and indexes are real. The workload and lookup timings are synthetic.
func TestCompactClaimAgedAllocation(t *testing.T) {
	if os.Getenv("RUN_AGED_CLAIM_PROBE") != "1" {
		t.Skip("run in the dedicated disposable aged allocation probe")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
	defer cancel()
	dbURL := dbtest.DatabaseURL(t, "aged claim storage")
	legacy := dbtest.SetupSchemaPool(t, ctx, dbURL, "aged_text_claims")
	compact := dbtest.SetupSchemaPool(t, ctx, dbURL, "aged_binary_claims")
	before := func(name string) bool { return name < "000176_" }
	if err := dbmigrate.MigrateMatching(ctx, legacy, "aged-text-claims", before); err != nil {
		t.Fatal(err)
	}
	if err := dbmigrate.Migrate(ctx, compact, "aged-binary-claims"); err != nil {
		t.Fatal(err)
	}
	for _, variant := range []struct {
		name, table, write, remove, lookup string
		pool                               *pgxpool.Pool
	}{
		{
			name: "legacy", table: "applied_stat_deltas", pool: legacy,
			write:  "INSERT INTO applied_stat_deltas(event_id,projection,applied_at) SELECT event_id,projection,applied_at FROM claim_fixture WHERE cohort=$1 ON CONFLICT DO NOTHING",
			remove: "DELETE FROM applied_stat_deltas d USING claim_fixture f WHERE f.cohort=$1 AND d.event_id=f.event_id AND d.projection=f.projection",
			lookup: "SELECT applied_at FROM applied_stat_deltas WHERE event_id=$1 AND projection='profile_public_stats'",
		},
		{
			name: "compact", table: "applied_stat_delta_keys", pool: compact,
			write:  "INSERT INTO applied_stat_delta_keys(event_key,projection_code,applied_at) SELECT stat_delta_event_key(f.event_id),c.code,f.applied_at FROM claim_fixture f JOIN stat_delta_projection_codes c ON c.name=f.projection WHERE f.cohort=$1 ON CONFLICT DO NOTHING",
			remove: "DELETE FROM applied_stat_delta_keys d USING claim_fixture f,stat_delta_projection_codes c WHERE f.cohort=$1 AND c.name=f.projection AND d.event_key=stat_delta_event_key(f.event_id) AND d.projection_code=c.code",
			lookup: "SELECT applied_at FROM applied_stat_delta_keys WHERE event_key=stat_delta_event_key($1) AND projection_code=(SELECT code FROM stat_delta_projection_codes WHERE name='profile_public_stats')",
		},
	} {
		pool := variant.pool
		if _, err := pool.Exec(ctx, `
			CREATE TABLE claim_fixture AS
			SELECT md5('aged:'||i)||md5('fixture:'||i) AS event_id,
			       (ARRAY['profile_public_stats','author_activity_daily','author_hashtag_daily',
			              'author_hourly_activity','content_fingerprint','nutzap_economics',
			              'live_chat','group_message'])[n] AS projection,
			       timestamptz '2026-10-01 00:00:00+00' + make_interval(secs=>i) AS applied_at,
			       i % 8 AS cohort
			FROM generate_series(1,10000) AS e(i)
			CROSS JOIN LATERAL generate_series(1,CASE WHEN i % 103=0 THEN 8 WHEN i % 5=0 THEN 4 WHEN i % 3=0 THEN 2 ELSE 1 END) AS c(n)
		`); err != nil {
			t.Fatal(err)
		}
		var expected int64
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM claim_fixture WHERE cohort < 4").Scan(&expected); err != nil {
			t.Fatal(err)
		}
		var walStart string
		if err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&walStart); err != nil {
			t.Fatal(err)
		}
		for cycle := range 12 {
			if cycle >= 4 {
				requireClaimFixtureExec(t, ctx, pool, variant.remove, (cycle-4)%4)
			}
			cohort := cycle % 4
			requireClaimFixtureExec(t, ctx, pool, variant.write, cohort)
			requireClaimFixtureExec(t, ctx, pool, variant.write, cohort) // idempotent retry
			if cycle == 3 || cycle == 11 {
				var rows, total, heap, index, registry int64
				if err := pool.QueryRow(ctx, "SELECT count(*) FROM applied_stat_deltas").Scan(&rows); err != nil {
					t.Fatal(err)
				}
				if err := pool.QueryRow(ctx, `
					SELECT pg_total_relation_size($1::regclass), pg_relation_size($1::regclass), pg_indexes_size($1::regclass),
					       coalesce(pg_total_relation_size(to_regclass('stat_delta_projection_codes')),0)
				`, variant.table).Scan(&total, &heap, &index, &registry); err != nil {
					t.Fatal(err)
				}
				if rows != expected {
					t.Fatalf("%s cycle %d stored %d claims, expected %d", variant.name, cycle, rows, expected)
				}
				t.Logf("%s cycle=%d claims=%d heap=%d indexes=%d total_with_registry=%d",
					variant.name, cycle, rows, heap, index, total+registry)
			}
		}

		var walBytes int64
		if err := pool.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint", walStart).Scan(&walBytes); err != nil {
			t.Fatal(err)
		}
		t.Logf("%s cluster_wal_bytes=%d", variant.name, walBytes)

		// Pipeline setup overhead is excluded; these are sequential warm
		// client round trips, not cold-cache or high-concurrency results.
		var samples []time.Duration
		for n := range 250 {
			event := 1 + (n*8)%9999
			var id string
			if err := pool.QueryRow(ctx, "SELECT md5('aged:'||$1::int)||md5('fixture:'||$1::int)", event).Scan(&id); err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			var stamp time.Time
			if err := pool.QueryRow(ctx, variant.lookup, id).Scan(&stamp); err != nil {
				t.Fatal(err)
			}
			if !stamp.Equal(time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(event) * time.Second)) {
				t.Fatal("aged reload changed an application timestamp")
			}
			if n >= 50 {
				samples = append(samples, time.Since(start))
			}
		}
		slices.Sort(samples)
		t.Logf("%s warm point p50=%v p95=%v p99=%v", variant.name, samples[99], samples[189], samples[197])
	}
}

func requireClaimFixtureExec(t *testing.T, ctx context.Context, pool *pgxpool.Pool, statement string, cohort int) {
	t.Helper()
	if _, err := pool.Exec(ctx, statement, cohort); err != nil {
		t.Fatal(err)
	}
}
