package derivation

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

const oldDailyPropagationSQL = `
INSERT INTO relay_propagation_daily (
	day, relay_url, events_seen, first_seen_count, exclusive_count,
	latency_p50_ms, latency_p90_ms, future_dated_count, untrusted_event_share, kind_mix
)
SELECT
	$1::date,
	er.relay_url,
	count(*)::bigint,
	count(*) FILTER (WHERE er.is_first_seen)::bigint,
	count(*) FILTER (WHERE per_event.relay_n = 1)::bigint,
	COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY lat.latency_ms) FILTER (WHERE lat.latency_ms BETWEEN 0 AND 86400000), 0),
	COALESCE(percentile_cont(0.9) WITHIN GROUP (ORDER BY lat.latency_ms) FILTER (WHERE lat.latency_ms BETWEEN 0 AND 86400000), 0),
	count(*) FILTER (WHERE lat.latency_ms < 0)::bigint,
	CASE
		WHEN NOT EXISTS (SELECT 1 FROM trust_graph_snapshot) THEN NULL
		ELSE count(*) FILTER (WHERE ts.pubkey IS NULL)::double precision / NULLIF(count(*), 0)
	END,
	COALESCE(kind_mix.mix, '{}'::jsonb)
FROM event_relays er
JOIN events e ON e.id = er.event_id
JOIN (
	SELECT event_id, count(*)::bigint AS relay_n
	FROM event_relays
	WHERE seen_at >= $1::date AND seen_at < $1::date + interval '1 day'
	GROUP BY event_id
) per_event ON per_event.event_id = er.event_id
CROSS JOIN LATERAL (
	SELECT (EXTRACT(EPOCH FROM (er.seen_at - to_timestamp(e.created_at))) * 1000)::double precision AS latency_ms
) lat
LEFT JOIN trust_graph_snapshot ts ON ts.pubkey = e.pubkey
LEFT JOIN (
	SELECT per_kind.relay_url, jsonb_object_agg(per_kind.kind::text, per_kind.n) AS mix
	FROM (
		SELECT er2.relay_url, e2.kind, count(*)::bigint AS n
		FROM event_relays er2
		JOIN events e2 ON e2.id = er2.event_id
		WHERE er2.seen_at >= $1::date
		  AND er2.seen_at < $1::date + interval '1 day'
		  AND NOT EXISTS (
		      SELECT 1 FROM relay_probe_identities spi
		      WHERE spi.pubkey = e2.pubkey
		        AND (spi.expires_at IS NULL OR spi.expires_at > now())
		  )
		GROUP BY er2.relay_url, e2.kind
	) per_kind
	GROUP BY per_kind.relay_url
) kind_mix ON kind_mix.relay_url = er.relay_url
WHERE er.seen_at >= $1::date AND er.seen_at < $1::date + interval '1 day'
  AND NOT EXISTS (
      SELECT 1 FROM relay_probe_identities spi
      WHERE spi.pubkey = e.pubkey
        AND (spi.expires_at IS NULL OR spi.expires_at > now())
  )
GROUP BY er.relay_url, kind_mix.mix
ON CONFLICT (day, relay_url) DO UPDATE
SET events_seen = EXCLUDED.events_seen,
    first_seen_count = EXCLUDED.first_seen_count,
    exclusive_count = EXCLUDED.exclusive_count,
    latency_p50_ms = EXCLUDED.latency_p50_ms,
    latency_p90_ms = EXCLUDED.latency_p90_ms,
    future_dated_count = EXCLUDED.future_dated_count,
    untrusted_event_share = EXCLUDED.untrusted_event_share,
    kind_mix = EXCLUDED.kind_mix
`

func TestDailyPropagationUnderTempLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("large PostgreSQL fixture")
	}
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "daily ecosystem rollup"), "daily_propagation")
	if err := dbmigrate.Migrate(ctx, pool, "test-v1"); err != nil {
		t.Fatal(err)
	}
	for _, fixture := range []struct {
		name   string
		events int
		wide   bool
	}{
		{"small", 300, false},
		{"representative", 75000, true},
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
			exec(`
				SET LOCAL TIME ZONE 'UTC';
				SET LOCAL work_mem = '64MB';
				SET LOCAL temp_file_limit = '64MB';
				SET LOCAL statement_timeout = '90s';
			`)
			exec(`
				INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json, first_seen_at)
				SELECT lpad(to_hex(i),64,'0'), lpad(to_hex(i % 7001),64,'0'),
				       extract(epoch FROM TIMESTAMPTZ '2026-12-25')::bigint +
				       CASE WHEN i % 23 = 0 THEN 86400 WHEN i % 41 = 0 THEN -86500 ELSE i % 49000 END,
				       CASE WHEN i % 4 = 0 THEN 1 ELSE 30000 + (i % 83) END,
				       repeat('a',128), '', '{}'::jsonb, TIMESTAMPTZ '2026-12-25'
				FROM generate_series(1, $1::integer) i
			`, fixture.events)
			exec(`
				INSERT INTO event_relays (event_id, relay_url, seen_at, is_first_seen, pubkey)
				SELECT id, 'wss://relay-' || (CASE WHEN slot = 1 AND i % 10 <> 0 THEN 0
				                                  ELSE 1 + (i + slot) % 17 END) || '.example',
				       TIMESTAMPTZ '2026-12-25' +
				           CASE WHEN i % 71 = 0 THEN interval '1 day'
				                WHEN i % 79 = 0 THEN interval '-1 microsecond'
				                ELSE (i % 49000 + slot - 1) * interval '1 second' END,
				       slot = 1, pubkey
				FROM generate_series(1, $1::integer) i
				JOIN events ON id=lpad(to_hex(i),64,'0')
				CROSS JOIN LATERAL generate_series(1, 1 + i % 4) slot
			`, fixture.events)
			exec(`
				INSERT INTO relay_probe_identities (pubkey, expires_at) VALUES
					(lpad(to_hex(29),64,'0'), NULL),
					(lpad(to_hex(39),64,'0'), now() - interval '1 hour');
				ANALYZE events;
				ANALYZE event_relays;
			`)
			if fixture.wide {
				exec(`
					INSERT INTO trust_graph_snapshot (pubkey, min_hops)
					SELECT lpad(to_hex(i),64,'0'), 1 FROM generate_series(1, 2000, 3) i;
					INSERT INTO relay_registry (url_key, normalized_url, admission_state)
					SELECT 'key-' || i, 'wss://relay-' || i || '.example', 'active'
					FROM generate_series(0, 7) i;
					ANALYZE relay_registry;
					ANALYZE trust_graph_snapshot;
				`)
			}
			const day = "2026-12-25"
			if fixture.wide {
				exec("SAVEPOINT old_daily")
				_, err := tx.Exec(ctx, oldDailyPropagationSQL, day)
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) || pgErr.Code != "53400" {
					t.Fatalf("old daily propagation SQLSTATE = %v, want 53400", err)
				}
				t.Logf("old propagation at 64 MiB: %s", pgErr.Message)
				exec("ROLLBACK TO SAVEPOINT old_daily")
				exec("SET LOCAL temp_file_limit = '512MB'")
			}
			logDailyPropagationPlan(t, ctx, tx, "baseline", oldDailyPropagationSQL, day)
			exec("CREATE TEMP TABLE propagation_expected ON COMMIT DROP AS TABLE relay_propagation_daily")
			exec("TRUNCATE relay_propagation_daily")
			exec("SET LOCAL temp_file_limit = '64MB'")
			logDailyPropagationPlan(t, ctx, tx, "candidate", dailyPropagationSQL, day)
			var differences int
			if err := tx.QueryRow(ctx, `
				SELECT count(*) FROM (
					(TABLE propagation_expected EXCEPT ALL TABLE relay_propagation_daily)
					UNION ALL
					(TABLE relay_propagation_daily EXCEPT ALL TABLE propagation_expected)
				) mismatch
			`).Scan(&differences); err != nil || differences != 0 {
				t.Fatalf("propagation parity differences = %d, error = %v", differences, err)
			}
			if fixture.wide {
				exec("TRUNCATE relay_propagation_daily")
				if err := tx.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				cfg := pool.Config()
				cfg.ConnConfig.RuntimeParams["work_mem"] = "64MB"
				cfg.ConnConfig.RuntimeParams["temp_file_limit"] = "64MB"
				runtimePool, err := pgxpool.NewWithConfig(ctx, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer runtimePool.Close()
				started := time.Now()
				if err := NewHandlers(runtimePool).RefreshEcosystemDailyRollupAt(ctx, time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)); err != nil {
					t.Fatalf("full daily publication: %v", err)
				}
				t.Logf("full daily publication committed in %s", time.Since(started))
			}
		})
	}
}

func logDailyPropagationPlan(t *testing.T, ctx context.Context, tx pgx.Tx, name, statement, day string) {
	t.Helper()
	rows, err := tx.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) "+statement, day)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s\n%s", name, strings.Join(lines, "\n"))
}

func TestEcosystemDailyUTCOnceAndAtomic(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "ecosystem daily scheduling"), "ecosystem_daily")
	if err := dbmigrate.Migrate(ctx, pool, "test-v1"); err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	// The worker can run with a session zone that has a different local day.
	cfg := pool.Config()
	cfg.ConnConfig.RuntimeParams["timezone"] = "America/Los_Angeles"
	zonePool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer zonePool.Close()
	h := NewHandlers(zonePool)
	tick := time.Date(2026, 12, 26, 0, 1, 0, 0, time.UTC)
	exec(`
		INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json,first_seen_at)
		SELECT id, 'pub', extract(epoch FROM TIMESTAMPTZ '2026-12-25')::bigint,
		       kind,'sig','','{}', TIMESTAMPTZ '2026-12-25'
		FROM (VALUES ('a',1),('b',3),('late',1),('other',7)) v(id,kind);
		INSERT INTO event_relays (event_id,relay_url,seen_at,is_first_seen,pubkey) VALUES
			('a','wss://a.example','2026-12-25 00:00:00Z',true,'pub'),
			('a','wss://b.example','2026-12-25 00:00:00.002Z',false,'pub'),
			('b','wss://a.example','2026-12-25 00:00:00.010Z',true,'pub'),
			('other','wss://a.example','2026-12-26 00:00:00Z',true,'pub');
		INSERT INTO relay_registry (url_key,normalized_url,admission_state) VALUES
			('key-a','wss://a.example','active'),('key-b','wss://b.example','probation');
	`)
	if err := h.RefreshEcosystemDailyRollupAt(ctx, tick); err != nil {
		t.Fatal(err)
	}
	exec(`
		INSERT INTO event_relays (event_id,relay_url,seen_at,is_first_seen,pubkey)
		VALUES ('late','wss://a.example','2026-12-25 00:00:00.001Z',true,'pub');
	`)
	if err := h.RefreshEcosystemDailyRollupAt(ctx, tick); err != nil {
		t.Fatal(err)
	}
	var matches int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM relay_propagation_daily WHERE day='2026-12-25' AND (
			(relay_url='wss://a.example' AND events_seen=2 AND first_seen_count=2 AND exclusive_count=1
			 AND latency_p50_ms=5 AND latency_p90_ms=9 AND untrusted_event_share IS NULL AND kind_mix='{"1":1,"3":1}')
			OR (relay_url='wss://b.example' AND events_seen=1 AND first_seen_count=0 AND exclusive_count=0
			    AND latency_p50_ms=2 AND kind_mix='{"1":1}'))
	`).Scan(&matches); err != nil || matches != 2 {
		t.Fatalf("previous UTC day did not stay exact: matches=%d err=%v", matches, err)
	}

	var shared int
	if err := pool.QueryRow(ctx, `
		SELECT shared_events FROM relay_overlap_daily
		WHERE day='2026-12-25' AND relay_a='wss://a.example' AND relay_b='wss://b.example'
	`).Scan(&shared); err != nil || shared != 1 {
		t.Fatalf("exact UTC overlap: shared=%d err=%v", shared, err)
	}

	// A second worker defers while the owner has the transaction lock.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('nostrmash-ecosystem-daily'))`); err != nil {
		t.Fatal(err)
	}
	next := tick.AddDate(0, 0, 1)
	if err := h.RefreshEcosystemDailyRollupAt(ctx, next); !errors.Is(err, ErrEcosystemDailyBusy) {
		t.Fatalf("overlapping refresh = %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// A failure at the final marker must roll back all second-day aggregates.
	exec(`
		CREATE FUNCTION fail_daily_marker() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE SQLSTATE '53400' USING MESSAGE = 'injected at daily marker';
		END;
		$$;
		CREATE TRIGGER fail_daily_marker BEFORE INSERT ON ecosystem_daily_rollup
		FOR EACH ROW EXECUTE FUNCTION fail_daily_marker();
	`)
	if err := h.RefreshEcosystemDailyRollupAt(ctx, next); err == nil {
		t.Fatal("injected marker failure did not reach caller")
	}
	if err := h.RefreshRelayWindowSnapshots(ctx); err != nil {
		t.Fatalf("daily failure affected homepage refresh: %v", err)
	}
	if latest, complete, err := h.EcosystemDailyPublication(ctx, next); err != nil || complete || latest.Format(time.DateOnly) != "2026-12-25" {
		t.Fatalf("failed day health: latest=%s complete=%v error=%v", latest, complete, err)
	}
	var secondDayRows int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM relay_propagation_daily WHERE day='2026-12-26'").Scan(&secondDayRows); err != nil || secondDayRows != 0 {
		t.Fatalf("partial day rows=%d err=%v", secondDayRows, err)
	}
	exec("DROP TRIGGER fail_daily_marker ON ecosystem_daily_rollup")
	for i := 1; i <= 2; i++ {
		at := tick.AddDate(0, 0, i)
		if err := h.RefreshEcosystemDailyRollupAt(ctx, at); err != nil {
			t.Fatalf("daily recovery at %s: %v", at, err)
		}
		if latest, complete, err := h.EcosystemDailyPublication(ctx, at); err != nil || !complete || !latest.Equal(at.AddDate(0, 0, -1).Truncate(24*time.Hour)) {
			t.Fatalf("publication at %s: latest=%s complete=%v err=%v", at, latest, complete, err)
		}
	}
	var markers int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM ecosystem_daily_rollup").Scan(&markers); err != nil || markers != 3 {
		t.Fatalf("markers=%d err=%v", markers, err)
	}
}
