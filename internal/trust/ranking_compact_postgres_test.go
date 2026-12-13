package trust

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"
)

// Runs the actual scan, staging and promotion on a disposable migrated
// Postgres schema. Large in-memory fixtures are benchmarked separately to
// avoid filling developer disks with several indexed edge-table copies.
func TestRuntime_DegreeSkewedRankingPostgres(t *testing.T) {
	if os.Getenv("NOSTRMASH_RANK_BENCH_POSTGRES") != "1" {
		t.Skip("set NOSTRMASH_RANK_BENCH_POSTGRES=1 and TEST_DATABASE_URL to benchmark the Postgres lifecycle")
	}
	ctx := context.Background()
	pool := setupTrustRuntimePool(t, ctx)
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id, pubkey, kind, created_at, sig, content, raw_json)
		SELECT key, key, 3, 0, 'benchmark', '', '{}'
		FROM (SELECT lpad(to_hex(i), 64, '0') AS key FROM generate_series(0, 9999) i) keys
	`); err != nil {
		t.Fatal(err)
	}
	tag, err := pool.Exec(ctx, `
		WITH authors AS (
			SELECT i, i / 1000 AS community,
				CASE WHEN i % 1000 < 20 THEN 1000
				     WHEN i % 1000 < 100 THEN 192
				     WHEN i % 1000 < 400 THEN 24 ELSE 0 END AS degree
			FROM generate_series(0, 9999) i
		), pairs AS (
			SELECT i, community*1000 + ((i+j) % 1000) AS peer
			FROM authors JOIN LATERAL generate_series(1, degree-1) j ON true
			UNION ALL
			SELECT i, ((community+1) % 10)*1000 + (i % 32)
			FROM authors WHERE degree > 0
		)
		INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at, derivation_version)
		SELECT lpad(to_hex(peer), 64, '0'), lpad(to_hex(i), 64, '0'), lpad(to_hex(i), 64, '0'), 0, 1
		FROM pairs
	`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_seeds (pubkey, is_active)
		SELECT lpad(to_hex(i), 64, '0'), true FROM generate_series(0,9500,500) i
	`); err != nil {
		t.Fatal(err)
	}
	r := NewRuntime(pool, false, true).WithSeedTeleport(true)
	var reference []rankNode
	for _, mode := range []struct {
		name    string
		compact bool
	}{{"warmup", false}, {"reference", false}, {"compact", true}} {
		r.WithCompactRanking(mode.compact)
		runID := insertTrustRunForRuntimeTest(t, ctx, pool, RunStatusRunning)
		started := time.Now()
		if err := r.executeGlobalScoresRun(ctx, runID, "postgres-only"); err != nil {
			t.Fatal(err)
		}
		computeElapsed := time.Since(started)
		if err := r.executePromoteRun(ctx, runID, "postgres-only"); err != nil {
			t.Fatal(err)
		}
		t.Logf("%s: %d edges, compute and stage %s, compute through recount %s", mode.name, tag.RowsAffected(), computeElapsed, time.Since(started))
		rows, err := pool.Query(ctx, "SELECT pubkey, score FROM trust_scores_global WHERE run_id=$1 ORDER BY rank", runID)
		if err != nil {
			t.Fatal(err)
		}
		var ranked []rankNode
		for rows.Next() {
			var row rankNode
			if err := rows.Scan(&row.Pubkey, &row.Score); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			ranked = append(ranked, row)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if len(ranked) != 10_000 {
			t.Fatalf("%s published %d rows, want 10000", mode.name, len(ranked))
		}
		if mode.compact {
			if !slices.Equal(ranked, reference) {
				t.Fatal("compact mismatch in published rank or score")
			}
		} else {
			reference = ranked
		}
	}
}
