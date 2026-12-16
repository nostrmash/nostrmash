package relayintel

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/relayregistry"
	"github.com/nostrmash/nostrmash/internal/store/retention"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

// TestRelayStatsRefreshBenchmark compares the three costly refresh statements
// on the same disposable PostgreSQL fixture. Eight memberships per account
// gives six million memberships at the default scale. It reports per-statement
// time and I/O and checks that the persisted aggregates agree.
//
//	RELAY_INTEL_REFRESH_BENCH=1 go test ./internal/relayintel -run '^TestRelayStatsRefreshBenchmark$' -v -count=1 -timeout 45m
//
// Set RELAY_INTEL_REFRESH_BENCH_LOAD=1 to run concurrent event inserts and
// superseded-event purges against the same fixture.
func TestRelayStatsRefreshBenchmark(t *testing.T) {
	if os.Getenv("RELAY_INTEL_REFRESH_BENCH") != "1" {
		t.Skip("set RELAY_INTEL_REFRESH_BENCH=1 to run the PostgreSQL refresh benchmark")
	}
	accounts := 750000
	if raw := os.Getenv("RELAY_INTEL_REFRESH_BENCH_ACCOUNTS"); raw != "" {
		var err error
		accounts, err = strconv.Atoi(raw)
		if err != nil || accounts < 100 {
			t.Fatalf("invalid benchmark account count %q", raw)
		}
	}
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "relay statistics benchmark"), "relay_stats_bench")
	if err := dbmigrate.Migrate(ctx, pool, "bench"); err != nil {
		t.Fatal(err)
	}
	seedStarted := time.Now()
	seedStatsRefreshBenchmark(t, ctx, pool, accounts)
	t.Logf("seeded %d accounts and %d memberships in %s", accounts, accounts*8, time.Since(seedStarted).Round(time.Millisecond))

	if os.Getenv("RELAY_INTEL_REFRESH_BENCH_LOAD") == "1" {
		loadContext, cancelLoad := context.WithCancel(ctx)
		done := make(chan statsBenchmarkLoadResult, 1)
		go func() { done <- runStatsBenchmarkLoad(loadContext, pool) }()
		defer func() {
			cancelLoad()
			result := <-done
			t.Logf("concurrent load inserted %d events and purged %d superseded events", result.inserted, result.purged)
			if result.err != nil {
				t.Errorf("concurrent benchmark load failed: %v", result.err)
			} else if result.inserted == 0 || result.purged == 0 {
				t.Error("benchmark finished without observing both kinds of concurrent work")
			}
		}()
	}

	const activityJoin = `LEFT JOIN (
	SELECT DISTINCT pubkey
	FROM author_activity_daily
	WHERE activity_date >= CURRENT_DATE - 30 AND post_count > 0
) active ON active.pubkey = base.pubkey
`
	baseline := strings.Replace(controlRankingsSQL, activityJoin, "", 1)
	if baseline == controlRankingsSQL {
		t.Fatal("baseline comparison could not identify the active-author join")
	}
	baseline = strings.Replace(baseline, "count(*) FILTER (WHERE active.pubkey IS NOT NULL)", `count(*) FILTER (WHERE EXISTS (
		SELECT 1 FROM author_activity_daily activity
		WHERE activity.pubkey = base.pubkey
		  AND activity.activity_date >= CURRENT_DATE - 30
		  AND activity.post_count > 0
	))`, 1)

	var expected string
	for _, variant := range []struct {
		name     string
		rankings string
		stage    bool
	}{
		{name: "previous", rankings: baseline},
		{name: "active_authors_once", rankings: controlRankingsSQL},
		{name: "reuse_memberships", rankings: controlRankingsSQL, stage: true},
		{name: "narrow_rankings", rankings: refreshRankingsSQL, stage: true},
	} {
		t.Run(variant.name, func(t *testing.T) {
			signature := measureStatsRefreshBenchmark(t, ctx, pool, variant.rankings, variant.stage)
			if expected == "" {
				expected = signature
			} else if signature != expected {
				t.Fatalf("ranking, adoption or declarer counts changed: got %s, want %s", signature, expected)
			}
		})
	}
	t.Run("refresh_transaction", func(t *testing.T) {
		started := time.Now()
		if err := RefreshStats(ctx, pool, statsBenchmarkExcluded, 0); err != nil {
			t.Fatal(err)
		}
		var rankings, duration int64
		if err := pool.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM relay_role_stats), last_duration_ms
			FROM relay_intel_snapshot WHERE id
		`).Scan(&rankings, &duration); err != nil {
			t.Fatal(err)
		}
		if rankings == 0 {
			t.Fatal("refresh published no ranked rows")
		}
		t.Logf("complete refresh committed %d rankings in %s (recorded %d ms)",
			rankings, time.Since(started).Round(time.Millisecond), duration)
		started = time.Now()
		relays, total, err := relayregistry.NewStore(pool).ListScopedPopularRelays(ctx, relayregistry.PopularPublic, 3, 50)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("scoped ranking returned %d of %d endpoints in %s", len(relays), total, time.Since(started))

	})
}

const controlRankingsSQL = `
INSERT INTO relay_role_stats (
	url_key, role, endpoint_url, endpoint_type,
	distinct_users, trust_weighted, active_users,
	modern_users, legacy_users, net_user_delta_7d, computed_at
)
SELECT
	base.url_key,
	base.role,
	min(base.endpoint_url),
	min(base.endpoint_type),
	count(*),
	COALESCE(sum(LEAST(GREATEST(ts.score, 0), 1)), 0),
	count(*) FILTER (WHERE active.pubkey IS NOT NULL),
	count(*) FILTER (WHERE base.modern),
	count(*) FILTER (WHERE base.legacy),
	0,
	now()
FROM (
	SELECT url_key, role, min(endpoint_url) AS endpoint_url, min(endpoint_type) AS endpoint_type, pubkey,
	       bool_or(declaration_source = 'modern') AS modern,
	       bool_or(declaration_source = 'legacy') AS legacy
	FROM pg_temp.relay_stats_input
	GROUP BY url_key, role, pubkey
) base
LEFT JOIN trust_scores_global ts ON ts.pubkey = base.pubkey
LEFT JOIN (
	SELECT DISTINCT pubkey
	FROM author_activity_daily
	WHERE activity_date >= CURRENT_DATE - 30 AND post_count > 0
) active ON active.pubkey = base.pubkey
GROUP BY base.url_key, base.role
`

const statsBenchmarkExcluded = "0000000000000000000000000000000000000000000000000000000000989681"

type statsBenchmarkLoadResult struct {
	inserted int64
	purged   int64
	err      error
}

func runStatsBenchmarkLoad(ctx context.Context, pool *pgxpool.Pool) statsBenchmarkLoadResult {
	purger := retention.New(pool)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var result statsBenchmarkLoadResult
	for sequence := int64(100000000); ctx.Err() == nil; sequence += 20 {
		// Insert notes and disposable superseded profiles. Neither input changes
		// the relay memberships being compared by the benchmark.
		_, err := pool.Exec(ctx, `
			WITH inserted AS (
				INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json, first_seen_at)
				SELECT lpad(to_hex(i), 64, '0'), lpad(to_hex(i+1), 64, '0'), 1700000000,
				       CASE WHEN i % 2 = 0 THEN 1 ELSE 0 END,
				       repeat('a', 128), '', '{}'::jsonb, now() - interval '2 days'
				FROM generate_series($1::bigint, $1::bigint + 19) AS i
				RETURNING id, kind, created_at
			)
			INSERT INTO replaceable_event_purge (event_id, created_at)
			SELECT id, created_at FROM inserted WHERE kind = 0
		`, sequence)
		if err == nil {
			result.inserted += 20
			cutoff := time.Now().Add(-time.Hour)
			var purged int64
			purged, err = purger.PurgeSupersededReplaceableEvents(ctx, cutoff, cutoff, 20)
			result.purged += purged
		}
		if err != nil {
			if ctx.Err() == nil {
				result.err = err
			}
			break
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	return result
}

func seedStatsRefreshBenchmark(t *testing.T, ctx context.Context, pool *pgxpool.Pool, accounts int) {
	t.Helper()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Limit each seed batch's sort and WAL footprint on the disposable server.
	for lo := 1; lo <= accounts; lo += 50000 {
		hi := lo + 49999
		if hi > accounts {
			hi = accounts
		}
		exec(`
			INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
			SELECT lpad(to_hex(i), 64, '0'), lpad(to_hex(i+10000000), 64, '0'), 1700000000,
			       CASE WHEN i % 20 = 0 THEN 3 WHEN i % 20 = 1 THEN 10006 ELSE 10002 END,
			       repeat('a', 128), '', '{}'::jsonb
			FROM generate_series($1::int, $2::int) AS i
		`, lo, hi)
		exec(`
			INSERT INTO relay_config_heads (pubkey, source_kind, event_id, created_at, declaration_source, membership_count)
			SELECT lpad(to_hex(i+10000000), 64, '0'),
			       CASE WHEN i % 20 = 0 THEN 3 WHEN i % 20 = 1 THEN 10006 ELSE 10002 END,
			       lpad(to_hex(i), 64, '0'), 1700000000,
			       CASE WHEN i % 20 = 0 THEN 'legacy' ELSE 'modern' END, 8
			FROM generate_series($1::int, $2::int) AS i
		`, lo, hi)
		exec(`
			INSERT INTO relay_role_memberships (
				pubkey, role, url_key, source_kind, endpoint_url, endpoint_type,
				source_event_id, created_at, declaration_source, public_safe
			)
			SELECT lpad(to_hex(i+10000000), 64, '0'),
			       CASE WHEN i % 20 = 1 THEN 'blocked' WHEN slot % 2 = 0 THEN 'public_inbox' ELSE 'public_outbox' END,
			       'relay-' || ((i + slot * 37) % 512),
			       CASE WHEN i % 20 = 0 THEN 3 WHEN i % 20 = 1 THEN 10006 ELSE 10002 END,
			       'wss://relay-' || ((i + slot * 37) % 512) || '.example', 'nostr_relay',
			       lpad(to_hex(i), 64, '0'), 1700000000,
			       CASE WHEN i % 20 = 0 THEN 'legacy' ELSE 'modern' END, (i % 47 <> 0)
			FROM generate_series($1::int, $2::int) AS i
			CROSS JOIN generate_series(1, 8) AS slot
		`, lo, hi)
	}
	exec(`
		INSERT INTO author_activity_daily (pubkey, activity_date, post_count)
		SELECT lpad(to_hex(i+10000000), 64, '0'), CURRENT_DATE - days, CASE WHEN i % 31 = 0 THEN 0 ELSE 1 END
		FROM generate_series(1, $1::int, 3) AS i
		CROSS JOIN (VALUES (1), (30), (31)) AS activity(days)
	`, accounts)
	exec(`
		WITH run AS (
			INSERT INTO trust_runs (status, derivation_name, target_version)
			VALUES ('succeeded', 'trust_scores_global', 3) RETURNING id
		)
		INSERT INTO trust_scores_global (pubkey, score, rank, run_id, derivation_name, target_version)
		SELECT lpad(to_hex(i+10000000), 64, '0'), (i % 20) / 20.0, i, run.id, 'trust_scores_global', 3
		FROM generate_series(1, $1::int, 2) AS i CROSS JOIN run
	`, accounts)
	exec(`
		INSERT INTO deletion_events (event_id, deleter_pubkey, target_event_id, created_at, derivation_version)
		SELECT lpad(to_hex(i), 64, '0'), lpad(to_hex(i+10000000), 64, '0'),
		       lpad(to_hex(CASE WHEN i % 100 = 0 THEN i ELSE i+20000000 END), 64, '0'), 1700000001, 1
		FROM generate_series(5, $1::int, 5) AS i
	`, accounts)
	exec(`
		INSERT INTO relay_probe_identities (pubkey) VALUES (lpad(to_hex(10000005), 64, '0'));
		ANALYZE relay_role_memberships;
		ANALYZE relay_config_heads;
		ANALYZE author_activity_daily;
		ANALYZE trust_scores_global;
		ANALYZE deletion_events;
	`)
}

func measureStatsRefreshBenchmark(t *testing.T, ctx context.Context, pool *pgxpool.Pool, rankings string, stage bool) string {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `
		SET LOCAL enable_nestloop = off;
		SET LOCAL statement_timeout = '2min';
		SET LOCAL work_mem = '64MB';
		SET LOCAL random_page_cost = 1.1;
		SET LOCAL effective_cache_size = '20GB';
	`); err != nil {
		t.Fatal(err)
	}
	if workMem := os.Getenv("RELAY_INTEL_REFRESH_BENCH_WORK_MEM"); workMem != "" {
		if _, err := tx.Exec(ctx, "SELECT set_config('work_mem',$1,true)", workMem); err != nil {
			t.Fatal(err)
		}
	}
	var stagedBytes atomic.Int64
	var finishSampling func() tempDirSample
	if os.Getenv("RELAY_INTEL_REFRESH_BENCH_SAMPLE_TEMP") == "1" {
		finishSampling = sampleRelayTempDirectory(t, ctx, pool, &stagedBytes)
	}
	started := time.Now()
	adoption, declarers := refreshAdoptionSQL, refreshDeclarersSQL
	var rankingArgs, declarerArgs []any
	adoptionArgs := []any{RoleBlocked, RolePublicInbox, RolePublicOutbox}
	if stage {
		if err := stageRelayStatsInput(ctx, tx, statsBenchmarkExcluded); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "ANALYZE pg_temp.relay_stats_input"); err != nil {
			t.Fatal(err)
		}
		var stageSize int64
		if err := tx.QueryRow(ctx, `SELECT
			pg_total_relation_size('pg_temp.relay_stats_live_heads') +
			pg_total_relation_size('pg_temp.relay_stats_modern_pubkeys') +
			pg_total_relation_size('pg_temp.relay_stats_input')`).Scan(&stageSize); err != nil {
			t.Fatal(err)
		}
		stagedBytes.Store(stageSize)
		t.Logf("three membership staging relations allocated %d bytes", stageSize)
		explainStatsRefreshBenchmark(t, ctx, tx, "adoption without public union", `
			INSERT INTO relay_endpoint_adoption (url_key, endpoint_url, endpoint_type, distinct_users, computed_at)
			SELECT url_key, min(endpoint_url), min(endpoint_type), count(DISTINCT pubkey), now()
			FROM pg_temp.relay_stats_input WHERE role <> $1 GROUP BY url_key
		`, RoleBlocked)
		if _, err := tx.Exec(ctx, "DELETE FROM relay_endpoint_adoption"); err != nil {
			t.Fatal(err)
		}
	} else {
		const source = "FROM pg_temp.relay_stats_input"
		const direct = "FROM relay_effective_memberships"
		rankings = strings.Replace(rankings, source, direct+"\nWHERE "+refreshMembershipFilter, 1)
		adoption = strings.Replace(adoption, source+"\nWHERE role <> $1",
			direct+"\nWHERE role <> $2 AND "+refreshMembershipFilter, 1)
		adoption = strings.Replace(adoption, "IN ($2, $3)", "IN ($3, $4)", 1)
		declarers = strings.Replace(declarers, source, direct+"\nWHERE "+refreshMembershipFilter, 1)
		rankingArgs = []any{statsBenchmarkExcluded}
		adoptionArgs = []any{statsBenchmarkExcluded, RoleBlocked, RolePublicInbox, RolePublicOutbox}
		declarerArgs = []any{statsBenchmarkExcluded}
	}
	explainStatsRefreshBenchmark(t, ctx, tx, "rankings", rankings, rankingArgs...)
	explainStatsRefreshBenchmark(t, ctx, tx, "adoption", adoption, adoptionArgs...)
	explainStatsRefreshBenchmark(t, ctx, tx, "declarers",
		"CREATE TEMP TABLE relay_benchmark_declarers ON COMMIT DROP AS "+declarers, declarerArgs...)
	t.Logf("combined phase time %s", time.Since(started).Round(time.Millisecond))
	if finishSampling != nil {
		peak := finishSampling()
		if peak.reads == 0 || peak.err != nil {
			t.Fatalf("no reliable temporary-file samples: %v", peak.err)
		}
		t.Logf("combined default temp directory sampled peak=%d bytes from %d observations", peak.bytes, peak.reads)
		t.Logf("sampled scratch lower bound with live staging=%d bytes", peak.withStageBytes)
	}

	// Ignore timestamps and harmless rounding differences from the order in
	// which PostgreSQL sums floating-point trust scores.
	var signature string
	if err := tx.QueryRow(ctx, `
		SELECT md5(jsonb_build_array(
			(SELECT jsonb_agg(to_jsonb(r) - 'computed_at' ||
					jsonb_build_object('trust_weighted', round(r.trust_weighted::numeric, 7))
					ORDER BY url_key, role) FROM relay_role_stats r),
			(SELECT jsonb_agg(to_jsonb(a) - 'computed_at' ORDER BY url_key) FROM relay_endpoint_adoption a),
			(SELECT jsonb_agg(to_jsonb(d) ORDER BY role) FROM pg_temp.relay_benchmark_declarers d)
		)::text)
	`).Scan(&signature); err != nil {
		t.Fatal(err)
	}
	return signature
}

type tempDirSample struct {
	bytes          int64
	withStageBytes int64
	reads          int
	err            error
}

// Measure live spill allocation separately from cumulative executor writes.
// Staging survives through the refresh transaction. Its measured allocation is
// included in samples taken after staging completes. Short-lived files between
// samples and temporary relations still being built can make this a lower bound.
func sampleRelayTempDirectory(t *testing.T, ctx context.Context, pool *pgxpool.Pool, stagedBytes *atomic.Int64) func() tempDirSample {
	t.Helper()
	sampling, cancel := context.WithCancel(ctx)
	var peak tempDirSample
	var wg sync.WaitGroup
	wg.Go(func() {
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			stageSize := stagedBytes.Load()
			var total int64
			err := pool.QueryRow(sampling, "SELECT coalesce(sum(size),0)::bigint FROM pg_ls_tmpdir()").Scan(&total)
			if err != nil {
				if sampling.Err() == nil {
					peak.err = err
				}
				return
			}
			peak.bytes = max(peak.bytes, total)
			peak.withStageBytes = max(peak.withStageBytes, stageSize+total)
			peak.reads++
			select {
			case <-sampling.Done():
				return
			case <-tick.C:
			}
		}
	})
	stop := func() tempDirSample {
		cancel()
		wg.Wait()
		return peak
	}
	t.Cleanup(func() { stop() })
	return stop
}

func explainStatsRefreshBenchmark(t *testing.T, ctx context.Context, tx pgx.Tx, phase, query string, args ...any) {
	t.Helper()
	var raw []byte
	if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) "+query, args...).Scan(&raw); err != nil {
		t.Fatalf("%s: %v", phase, err)
	}
	var plans []struct {
		ExecutionMS float64 `json:"Execution Time"`
		Plan        struct {
			Read      int64 `json:"Shared Read Blocks"`
			Local     int64 `json:"Local Written Blocks"`
			TempRead  int64 `json:"Temp Read Blocks"`
			TempWrite int64 `json:"Temp Written Blocks"`
		}
	}
	if err := json.Unmarshal(raw, &plans); err != nil || len(plans) != 1 {
		t.Fatalf("%s: invalid EXPLAIN output: %v", phase, err)
	}
	plan := plans[0]
	t.Logf("%s: %.1f ms, shared blocks read %d, temp blocks read %d, temp blocks written %d, local blocks written %d",
		phase, plan.ExecutionMS, plan.Plan.Read, plan.Plan.TempRead, plan.Plan.TempWrite, plan.Plan.Local)
}
