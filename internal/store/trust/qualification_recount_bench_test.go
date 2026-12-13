package trust_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// This opt-in experiment runs two Phase 4 publication cost models against the
// existing projection schema. It adds no runtime paths or database migration.
func TestQualificationRecountStrategies(t *testing.T) {
	if os.Getenv("NOSTRMASH_QUALIFICATION_BENCH") != "1" {
		t.Skip("set NOSTRMASH_QUALIFICATION_BENCH=1 and TEST_DATABASE_URL to run the qualification experiment")
	}
	ctx, pool, _ := setupTrustStore(t)
	execBenchSQL(t, ctx, pool, `
		CREATE TABLE bench_voters (pubkey text PRIMARY KEY);
		CREATE TABLE bench_delta (pubkey text PRIMARY KEY);
		CREATE TABLE bench_dirty (pubkey text PRIMARY KEY);
		CREATE UNLOGGED TABLE bench_stage (pubkey text PRIMARY KEY, n bigint NOT NULL);
		CREATE TABLE bench_epoch (pending boolean NOT NULL, differential boolean NOT NULL);
		INSERT INTO bench_epoch VALUES (false,false);
		CREATE TABLE bench_before (pubkey text PRIMARY KEY, n bigint NOT NULL);
		CREATE TABLE bench_after (pubkey text PRIMARY KEY, n bigint NOT NULL);
	`)
	populateQualificationBenchmarkGraph(t, ctx, pool)
	execBenchSQL(t, ctx, pool, `
		INSERT INTO bench_before (pubkey, n)
		SELECT e.followed_pubkey, count(*)
		FROM follower_edges e
		JOIN (SELECT lpad(to_hex(i),64,'0') AS pubkey FROM generate_series(0,9999,5) i) v
		ON v.pubkey=e.follower_pubkey
		GROUP BY e.followed_pubkey;
	`)
	for _, scenario := range []struct {
		name     string
		toChange int
		seedHubs bool
	}{
		{name: "sparse", toChange: 8},
		{name: "moderate", toChange: 80},
		{name: "high churn", toChange: 800},
		{name: "hub turnover", toChange: 8, seedHubs: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			execBenchSQL(t, ctx, pool, "TRUNCATE bench_voters, bench_delta, bench_dirty, bench_after, bench_stage")
			if scenario.seedHubs {
				execBenchSQL(t, ctx, pool, `
					INSERT INTO bench_delta (pubkey)
					SELECT lpad(to_hex(i),64,'0') FROM generate_series(0,$1::integer-1) i
				`, scenario.toChange)
			} else {
				execBenchSQL(t, ctx, pool, `
					INSERT INTO bench_delta (pubkey)
					SELECT id FROM events ORDER BY hashtextextended(id,42), id LIMIT $1
				`, scenario.toChange)
			}
			execBenchSQL(t, ctx, pool, `
				WITH old AS (
					SELECT lpad(to_hex(i),64,'0') AS pubkey FROM generate_series(0,9999,5) i
				), changed AS (
					(SELECT pubkey FROM old EXCEPT SELECT pubkey FROM bench_delta)
					UNION ALL
					(SELECT pubkey FROM bench_delta EXCEPT SELECT pubkey FROM old)
				)
				INSERT INTO bench_voters SELECT pubkey FROM changed
			`)
			execBenchSQL(t, ctx, pool, `
				INSERT INTO bench_after
				SELECT fe.followed_pubkey, count(*) FROM follower_edges fe
				JOIN bench_voters v ON v.pubkey=fe.follower_pubkey
				GROUP BY fe.followed_pubkey
			`)
			execBenchSQL(t, ctx, pool, "ANALYZE bench_voters; ANALYZE bench_delta")
			const statsRows = 120_000
			for _, mode := range []string{"bounded full", "staged full", "differential"} {
				differential := mode == "differential"
				staged := mode == "staged full"
				execBenchSQL(t, ctx, pool, `
					UPDATE profile_public_stats p
					SET trusted_follower_count=coalesce(b.n,0)
					FROM profile_public_stats target
					LEFT JOIN bench_before b ON b.pubkey=target.pubkey
					WHERE p.pubkey=target.pubkey
					AND p.trusted_follower_count IS DISTINCT FROM coalesce(b.n,0)
				`)
				// Perform a complete iteration after recorded bootstrap. The
				// differential variant accounts for persistent dirty writes.
				started := time.Now()
				outcome := recountBenchOutcome{}
				execBenchSQL(t, ctx, pool, "UPDATE bench_epoch SET pending=true, differential=$1", differential)
				targetTable := "profile_public_stats"
				if differential {
					outcome.observe(t, ctx, pool, `
						INSERT INTO bench_dirty
						SELECT DISTINCT e.followed_pubkey
						FROM bench_delta d JOIN follower_edges e ON e.follower_pubkey=d.pubkey
					`)
					execBenchSQL(t, ctx, pool, "ANALYZE bench_dirty")
					targetTable = "bench_dirty"
				}
				if staged {
					outcome.observe(t, ctx, pool, `
						INSERT INTO bench_stage
						SELECT e.followed_pubkey, count(v.pubkey)
						FROM follower_edges e JOIN bench_voters v ON v.pubkey=e.follower_pubkey
						GROUP BY e.followed_pubkey
					`)
					execBenchSQL(t, ctx, pool, "ANALYZE bench_stage")
				}
				probeStarted := time.Now()
				if staged || differential {
					checkQualificationLockProbe(t, ctx, pool, differential)
				}
				probeTime := time.Since(probeStarted)
				var initiallyReady int
				// Exclude the reporting scan from replay latency. The synthetic
				// contract reads the descriptor and withheld-target state together.
				readinessStarted := time.Now()
				err := pool.QueryRow(ctx, `
					SELECT count(*) FILTER (WHERE NOT e.pending OR (e.differential AND d.pubkey IS NULL))
					FROM profile_public_stats p CROSS JOIN bench_epoch e
					LEFT JOIN bench_dirty d USING (pubkey)
				`).Scan(&initiallyReady)
				if err != nil {
					t.Fatal(err)
				}
				if !differential && initiallyReady != 0 {
					t.Fatalf("%s leaked a qualified value during recount", mode)
				}
				reportingTime := time.Since(readinessStarted)
				var transientBytes int64
				if err := pool.QueryRow(ctx, "SELECT pg_total_relation_size('bench_dirty') + pg_total_relation_size('bench_stage')").Scan(&transientBytes); err != nil {
					t.Fatal(err)
				}
				// Recoverability uses keyset chunks. Each commit permits sibling
				// workers to proceed independently before the next page.
				const batch = 2000
				var cursor string
				for {
					var end string
					err := pool.QueryRow(ctx, fmt.Sprintf(`
						SELECT coalesce(max(pubkey),'') FROM (
							SELECT pubkey FROM %s WHERE pubkey > $1 ORDER BY pubkey LIMIT $2
						) page
					`, targetTable), cursor, batch).Scan(&end)
					if err != nil {
						t.Fatal(err)
					}
					if end == "" {
						break
					}
					statement := fmt.Sprintf(`
						WITH next AS (
							SELECT wanted.pubkey, count(v.pubkey) AS n
							FROM %s wanted
							LEFT JOIN follower_edges e ON e.followed_pubkey=wanted.pubkey
							LEFT JOIN bench_voters v ON v.pubkey=e.follower_pubkey
							WHERE wanted.pubkey > $1 AND wanted.pubkey <= $2
							GROUP BY wanted.pubkey
						)
						UPDATE profile_public_stats p
						SET trusted_follower_count=next.n, updated_at=now()
						FROM next
						WHERE p.pubkey=next.pubkey AND p.trusted_follower_count IS DISTINCT FROM next.n
					`, targetTable)
					if staged {
						statement = `
							UPDATE profile_public_stats p
							SET trusted_follower_count=coalesce(patch.n,0), updated_at=now()
							FROM profile_public_stats wanted
							LEFT JOIN bench_stage patch ON patch.pubkey=wanted.pubkey
							WHERE p.pubkey=wanted.pubkey AND wanted.pubkey > $1 AND wanted.pubkey <= $2
							AND p.trusted_follower_count IS DISTINCT FROM coalesce(patch.n,0)
						`
					}
					outcome.observe(t, ctx, pool, statement, cursor, end)
					cursor = end
				}
				if differential {
					outcome.observe(t, ctx, pool, "DELETE FROM bench_dirty")
				}
				execBenchSQL(t, ctx, pool, "UPDATE bench_epoch SET pending=false")
				elapsed := time.Since(started) - reportingTime - probeTime
				if staged {
					// Exclude staging bytes from the next model. A crashed process
					// would rebuild the relation before publishing any counts.
					execBenchSQL(t, ctx, pool, "TRUNCATE bench_stage")
				}
				var mismatches int
				err = pool.QueryRow(ctx, `
					SELECT count(*) FROM profile_public_stats p
					LEFT JOIN bench_after b ON b.pubkey=p.pubkey
					WHERE p.trusted_follower_count IS DISTINCT FROM coalesce(b.n,0)
				`).Scan(&mismatches)
				if err != nil || mismatches != 0 {
					t.Fatalf("differential=%v mismatches=%d, error=%v", differential, mismatches, err)
				}
				t.Logf("%s elapsed=%s max statement=%s WAL=%d shared blocks=%d temp blocks=%d transient bytes=%d initially ready=%d/%d",
					mode, elapsed, outcome.maximum, outcome.wal, outcome.shared, outcome.temp, transientBytes, initiallyReady, statsRows)
			}
		})
	}
}

func populateQualificationBenchmarkGraph(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	execBenchSQL(t, ctx, pool, `
		INSERT INTO events (id, pubkey, kind, created_at, sig, content, raw_json)
		SELECT key, key, 3, 0, 'benchmark', '', '{}'
		FROM (SELECT lpad(to_hex(i), 64, '0') AS key FROM generate_series(0, 9999) i) keys;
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
		FROM pairs;
		INSERT INTO profile_public_stats (pubkey, follower_count, derivation_version)
		SELECT lpad(to_hex(i), 64, '0'), COALESCE(s.n, 0), 1
		FROM generate_series(0, 119999) i
		LEFT JOIN (SELECT followed_pubkey, count(*) AS n FROM follower_edges GROUP BY followed_pubkey)
		     AS s ON s.followed_pubkey=lpad(to_hex(i), 64, '0');
		ANALYZE profile_public_stats;
		ANALYZE follower_edges;
	`)
}

type recountBenchOutcome struct {
	maximum time.Duration
	wal     int64
	shared  int64
	temp    int64
}

type qualificationQueryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (o *recountBenchOutcome) observe(t *testing.T, ctx context.Context, pool qualificationQueryRower, statement string, args ...any) {
	t.Helper()
	var raw []byte
	started := time.Now()
	err := pool.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) "+strings.TrimSpace(statement), args...).Scan(&raw)
	if err != nil {
		t.Fatal(err)
	}
	o.maximum = max(o.maximum, time.Since(started))
	var plans []struct {
		Plan struct {
			WAL     int64 `json:"WAL Bytes"`
			Hits    int64 `json:"Shared Hit Blocks"`
			Reads   int64 `json:"Shared Read Blocks"`
			TempIn  int64 `json:"Temp Read Blocks"`
			TempOut int64 `json:"Temp Written Blocks"`
		}
	}
	if err := json.Unmarshal(raw, &plans); err != nil || len(plans) != 1 {
		t.Fatalf("unable to parse EXPLAIN format: %v", err)
	}
	p := plans[0].Plan
	o.wal += p.WAL
	o.shared += p.Hits + p.Reads
	o.temp += p.TempIn + p.TempOut
}

func execBenchSQL(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, query, args...); err != nil {
		t.Fatal(err)
	}
}

func checkQualificationLockProbe(t *testing.T, ctx context.Context, pool *pgxpool.Pool, differential bool) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var target string
	if differential {
		err = tx.QueryRow(ctx, `
			SELECT p.pubkey FROM profile_public_stats p JOIN bench_dirty d USING (pubkey)
			ORDER BY p.pubkey LIMIT 1 FOR UPDATE OF p
		`).Scan(&target)
	} else {
		err = tx.QueryRow(ctx, "SELECT pubkey FROM profile_public_stats ORDER BY pubkey LIMIT 1 FOR UPDATE").Scan(&target)
	}
	if err != nil {
		t.Fatal(err)
	}
	probe, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Rollback(ctx) }()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var observed int64
	var qualified *int64
	if err := probe.QueryRow(ctx, `
		SELECT p.follower_count,
		       CASE WHEN NOT e.pending OR (e.differential AND d.pubkey IS NULL) THEN p.trusted_follower_count END
		FROM profile_public_stats p CROSS JOIN bench_epoch e
		LEFT JOIN bench_dirty d USING (pubkey)
		WHERE p.pubkey=$1
	`, target).Scan(&observed, &qualified); err != nil || qualified != nil {
		t.Fatalf("reader lost observed or saw pending qualified count: %d / %v / %v", observed, qualified, err)
	}
	if _, err := probe.Exec(ctx, "SET LOCAL lock_timeout='20ms'"); err != nil {
		t.Fatal(err)
	}
	_, err = probe.Exec(ctx, "UPDATE profile_public_stats SET updated_at=now() WHERE pubkey=$1", target)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("expected a short lock timeout behind a concurrent graph writer, got %v", err)
	}
}
