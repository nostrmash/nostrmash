package relayintel

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

const oldAdoptionSQL = `
INSERT INTO relay_endpoint_adoption (url_key, endpoint_url, endpoint_type, distinct_users, computed_at, public_distinct_users)
SELECT url_key, min(endpoint_url), min(endpoint_type), count(DISTINCT pubkey), now(),
       count(DISTINCT pubkey) FILTER (WHERE role IN ($2, $3))
FROM pg_temp.relay_stats_input
WHERE role <> $1
GROUP BY url_key
`

func TestEndpointAdoptionUnderTempLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("large PostgreSQL fixture")
	}
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "endpoint adoption"), "endpoint_adoption")
	if err := dbmigrate.Migrate(ctx, pool, "bench"); err != nil {
		t.Fatal(err)
	}
	for _, fixture := range []struct {
		name     string
		accounts int
		skew     bool
	}{
		{"representative", 75000, false},
		{"skewed", 95000, true},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			exec := func(sql string, args ...any) {
				t.Helper()
				if _, err := tx.Exec(ctx, sql, args...); err != nil {
					t.Fatal(err)
				}
			}
			// Start at the already-filtered publication input. The DB tests for
			// RefreshStats exercise the production visibility and head filters.
			exec(`
				SET LOCAL enable_nestloop = off;
				SET LOCAL statement_timeout = '2min';
				SET LOCAL work_mem = '64MB';
				SET LOCAL temp_file_limit = '64MB';
			`)
			exec(`
				CREATE TEMP TABLE relay_stats_input ON COMMIT DROP AS
				SELECT CASE WHEN $2 AND i % 10 <> 0 THEN 'key-0'
				            ELSE 'key-' || ((i + 37 * ((slot - 1) / 2)) % 850) END AS url_key,
				       roles[(i + slot) % array_length(roles, 1) + 1] AS role,
				       'wss://endpoint.example/' || repeat(chr(97 + (slot * 3 + i) % 26), 75 + i % 520) AS endpoint_url,
				       CASE WHEN slot % 2 = 0 THEN 'nostr_relay' ELSE 'http_endpoint' END AS endpoint_type,
				       lpad(to_hex(i), 64, '0') AS pubkey,
				       'modern'::text AS declaration_source
				FROM generate_series(1, $1::integer) i
				CROSS JOIN generate_series(1, 4) slot
				CROSS JOIN (VALUES (ARRAY['public_inbox', 'public_outbox', 'blocked',
				                          'keypackage', 'dm_inbox', 'public_outbox'])) r(roles)
				UNION ALL SELECT 'blocked-only', 'blocked', 'wss://a.example', 'nostr_relay', repeat('0',64), 'modern'
				UNION ALL SELECT 'private-only', 'dm_inbox', 'wss://b.example', 'nostr_relay', repeat('0',64), 'modern'
			`, fixture.accounts, fixture.skew)
			exec("ANALYZE pg_temp.relay_stats_input")
			var staging int64
			if err := tx.QueryRow(ctx, "SELECT pg_total_relation_size('pg_temp.relay_stats_input')").Scan(&staging); err != nil {
				t.Fatal(err)
			}
			t.Logf("explicit staging %d bytes", staging)
			args := []any{RoleBlocked, RolePublicInbox, RolePublicOutbox}
			exec("SAVEPOINT old_adoption")
			_, err = tx.Exec(ctx, oldAdoptionSQL, args...)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "53400" {
				t.Fatalf("old adoption SQLSTATE = %v, want 53400", err)
			}
			t.Logf("old adoption at 64 MiB: %s", pgErr.Message)
			exec("ROLLBACK TO SAVEPOINT old_adoption")

			// A larger cap is used only for the disposable reference plan and
			// exact parity. The candidate runs with the production cap.
			exec("SET LOCAL temp_file_limit = '512MB'")
			logAdoptionPlan(t, ctx, tx, "baseline", oldAdoptionSQL, args)
			exec("CREATE TEMP TABLE adoption_expected ON COMMIT DROP AS TABLE relay_endpoint_adoption")
			exec("TRUNCATE relay_endpoint_adoption")
			exec("SET LOCAL temp_file_limit = '64MB'")
			logAdoptionPlan(t, ctx, tx, "candidate", refreshAdoptionSQL, args)
			var differences int
			if err := tx.QueryRow(ctx, `
				SELECT count(*) FROM (
					(TABLE adoption_expected EXCEPT ALL TABLE relay_endpoint_adoption)
					UNION ALL
					(TABLE relay_endpoint_adoption EXCEPT ALL TABLE adoption_expected)
				) mismatch
			`).Scan(&differences); err != nil || differences != 0 {
				t.Fatalf("adoption parity differences = %d, error = %v", differences, err)
			}
		})
	}
}

func logAdoptionPlan(t *testing.T, ctx context.Context, tx pgx.Tx, name, statement string, args []any) {
	t.Helper()
	rows, err := tx.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) "+statement, args...)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s\n%s", name, strings.Join(lines, "\n"))
}

func TestAdoptionPublicationRollsBackAfterFirstInsert(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "endpoint adoption atomicity"), "adoption_rollback")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	seedStatsRefreshBenchmark(t, ctx, pool, 100)

	exec := func(sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec(`
		CREATE SEQUENCE adoption_insert_attempts;
		CREATE FUNCTION fail_second_adoption_row() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('adoption_insert_attempts') % 2 = 0 THEN
				RAISE EXCEPTION 'injected adoption failure after first row';
			END IF;
			RETURN NEW;
		END;
		$$;
		CREATE TRIGGER fail_second_adoption_row BEFORE INSERT ON relay_endpoint_adoption
		FOR EACH ROW EXECUTE FUNCTION fail_second_adoption_row();
	`)
	fail := func() {
		t.Helper()
		err := RefreshStats(ctx, pool, statsBenchmarkExcluded, 0)
		if err == nil || !strings.Contains(err.Error(), "injected adoption failure after first row") {
			t.Fatalf("unexpected refresh result: %v", err)
		}
		if err := RecordStatsFailure(ctx, pool, err); err != nil {
			t.Fatal(err)
		}
	}
	fail()
	if _, ok, err := StatsAge(ctx, pool, time.Now()); ok || err != nil {
		t.Fatalf("first failed generation advertised publication: exists=%v err=%v", ok, err)
	}
	exec("ALTER TABLE relay_endpoint_adoption DISABLE TRIGGER fail_second_adoption_row")
	if err := RefreshStats(ctx, pool, statsBenchmarkExcluded, 0); err != nil {
		t.Fatal(err)
	}
	snapshot := func() string {
		t.Helper()
		var result string
		if err := pool.QueryRow(ctx, `
			SELECT jsonb_build_array(
				(SELECT to_jsonb(s) - 'last_error' - 'last_failure_at' FROM relay_intel_snapshot s),
				(SELECT jsonb_agg(a ORDER BY url_key) FROM relay_endpoint_adoption a),
				(SELECT jsonb_agg(r ORDER BY url_key, role) FROM relay_role_stats r),
				(SELECT jsonb_agg(h ORDER BY day, url_key, role) FROM relay_role_adoption_daily h)
			)::text
		`).Scan(&result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	before := snapshot()
	exec(`
		DELETE FROM relay_role_memberships WHERE url_key = (SELECT min(url_key) FROM relay_role_memberships);
		ALTER TABLE relay_endpoint_adoption ENABLE TRIGGER fail_second_adoption_row;
	`)
	fail()
	if after := snapshot(); after != before {
		t.Fatal("aborted refresh changed the adoption, ranking, daily history or generation marker")
	}
}
