package dbmigrate_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/statdelta"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

type claimProbeLayout uint8

const (
	claimProbeLegacy claimProbeLayout = iota
	claimProbeBinary
	claimProbeProjectionCode
)

// Small deterministic allocation and warm lookup probe. The migrated tables
// and indexes are real. The workload and lookup timings are synthetic.
func TestCompactClaimAgedAllocation(t *testing.T) {
	if os.Getenv("RUN_AGED_CLAIM_PROBE") != "1" {
		t.Skip("run in the dedicated disposable aged allocation probe")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	dbURL := dbtest.DatabaseURL(t, "aged claim storage")
	legacy := dbtest.SetupSchemaPool(t, ctx, dbURL, "aged_text_claims")
	compact := dbtest.SetupSchemaPool(t, ctx, dbURL, "aged_binary_claims")
	projectionCode := dbtest.SetupSchemaPool(t, ctx, dbURL, "aged_text_keys_with_codes")
	before := func(name string) bool { return name < "000176_" }
	if err := dbmigrate.MigrateMatching(ctx, legacy, "aged-text-claims", before); err != nil {
		t.Fatal(err)
	}
	if err := dbmigrate.Migrate(ctx, compact, "aged-binary-claims"); err != nil {
		t.Fatal(err)
	}
	if err := dbmigrate.Migrate(ctx, projectionCode, "aged-text-keys-with-codes"); err != nil {
		t.Fatal(err)
	}
	// Keep the real code registry and equivalent indexes and foreign key.
	// This variant changes only the physical event-key representation.
	if _, err := projectionCode.Exec(ctx, `
		CREATE TABLE applied_stat_delta_text_keys (
		    event_key text NOT NULL,
		    projection_code smallint NOT NULL REFERENCES stat_delta_projection_codes(code),
		    applied_at timestamptz NOT NULL DEFAULT now(),
		    PRIMARY KEY (event_key, projection_code)
		);
		CREATE INDEX idx_applied_stat_delta_text_keys_applied_at ON applied_stat_delta_text_keys(applied_at);
		CREATE OR REPLACE VIEW applied_stat_deltas AS
		SELECT k.event_key AS event_id, c.name AS projection, k.applied_at
		FROM applied_stat_delta_text_keys k JOIN stat_delta_projection_codes c ON c.code=k.projection_code;
	`); err != nil {
		t.Fatal(err)
	}

	variants := []struct {
		name, table, write, remove, lookup, retry string
		pool                                      *pgxpool.Pool
		layout                                    claimProbeLayout
	}{
		{
			name: "legacy", table: "applied_stat_deltas", pool: legacy, layout: claimProbeLegacy,
			write:  "INSERT INTO applied_stat_deltas(event_id,projection,applied_at) SELECT event_id,projection,applied_at FROM claim_fixture WHERE cohort=$1 ON CONFLICT DO NOTHING",
			remove: "DELETE FROM applied_stat_deltas d USING claim_fixture f WHERE f.cohort=$1 AND d.event_id=f.event_id AND d.projection=f.projection",
			lookup: "SELECT applied_at FROM applied_stat_deltas WHERE event_id=$1 AND projection='profile_public_stats'",
			retry:  "INSERT INTO applied_stat_deltas(event_id,projection) VALUES($1,'profile_public_stats') ON CONFLICT DO NOTHING",
		},
		{
			name: "compact-bound", table: "applied_stat_delta_keys", pool: compact, layout: claimProbeBinary,
			write:  "INSERT INTO applied_stat_delta_keys(event_key,projection_code,applied_at) SELECT stat_delta_event_key(f.event_id),c.code,f.applied_at FROM claim_fixture f JOIN stat_delta_projection_codes c ON c.name=f.projection WHERE f.cohort=$1 ON CONFLICT DO NOTHING",
			remove: "DELETE FROM applied_stat_delta_keys d USING claim_fixture f,stat_delta_projection_codes c WHERE f.cohort=$1 AND c.name=f.projection AND d.event_key=stat_delta_event_key(f.event_id) AND d.projection_code=c.code",
			lookup: "SELECT applied_at FROM applied_stat_delta_keys WHERE event_key=$1 AND projection_code=$2",
			retry:  "INSERT INTO applied_stat_delta_keys(event_key,projection_code) VALUES($1,$2) ON CONFLICT DO NOTHING",
		},
		{
			name: "projection-code-only", table: "applied_stat_delta_text_keys", pool: projectionCode, layout: claimProbeProjectionCode,
			write:  "INSERT INTO applied_stat_delta_text_keys(event_key,projection_code,applied_at) SELECT f.event_id,c.code,f.applied_at FROM claim_fixture f JOIN stat_delta_projection_codes c ON c.name=f.projection WHERE f.cohort=$1 ON CONFLICT DO NOTHING",
			remove: "DELETE FROM applied_stat_delta_text_keys d USING claim_fixture f,stat_delta_projection_codes c WHERE f.cohort=$1 AND c.name=f.projection AND d.event_key=f.event_id AND d.projection_code=c.code",
			lookup: "SELECT applied_at FROM applied_stat_delta_text_keys WHERE event_key=$1 AND projection_code=$2",
			retry:  "INSERT INTO applied_stat_delta_text_keys(event_key,projection_code) VALUES($1,$2) ON CONFLICT DO NOTHING",
		},
	}
	for _, variant := range variants {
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

	}
	var keys []string
	rows, err := legacy.Query(ctx, `
		SELECT event_id FROM claim_fixture
		WHERE projection='profile_public_stats' AND cohort < 4 ORDER BY event_id LIMIT 512
	`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		keys = append(keys, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(keys) != 512 {
		t.Fatalf("fixture keys=%d err=%v", len(keys), err)
	}

	for trial := range 3 {
		for offset := range variants {
			variant := variants[(trial+offset)%len(variants)]
			probeClaimReaders(t, ctx, variant.name, variant.pool, variant.lookup, variant.retry, keys, variant.layout)
		}
	}

	for trial := range 3 {
		for offset := range variants {
			variant := variants[(trial+offset)%len(variants)]
			probeClaimTransactions(t, ctx, variant.name, variant.pool, variant.table, variant.layout, keys)
		}
	}

	// Restart on the dedicated hosted service and drop the OS cache on its
	// ephemeral runner. Cold first reads exclude connection setup and readiness.
	dockerID := os.Getenv("CLAIM_COLD_POSTGRES_CONTAINER")
	if dockerID == "" {
		return
	}
	if os.Getenv("RUNNER_ENVIRONMENT") != "github-hosted" || legacy.Config().ConnConfig.Host != "localhost" ||
		!regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(dockerID) {
		t.Fatal("cold probe is limited to the dedicated ephemeral hosted service")
	}
	defer func() {
		recovery, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if output, err := exec.CommandContext(recovery, "docker", "start", dockerID).CombinedOutput(); err != nil {
			t.Errorf("restore hosted PostgreSQL after the cold probe: %v: %s", err, output)
		}
	}()
	type coldReaderTimings struct {
		prepare, firstRead, total, singleRoundTrip []time.Duration
	}
	cold := make([]coldReaderTimings, len(variants))
	for trial := range 13 {
		for offset := range variants {
			idx := (trial + offset) % len(variants)
			v := variants[idx]
			cmd := exec.CommandContext(ctx, "docker", "stop", "-t", "5", dockerID)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("stop hosted PostgreSQL service: %v: %s", err, out)
			}
			cmd = exec.CommandContext(ctx, "sudo", "sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches")
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("drop hosted filesystem cache: %v: %s", err, out)
			}
			cmd = exec.CommandContext(ctx, "docker", "start", dockerID)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("start hosted PostgreSQL service: %v: %s", err, out)
			}
			legacy.Reset()
			compact.Reset()
			projectionCode.Reset()
			startup, stop := context.WithTimeout(ctx, 10*time.Second)
			for err := v.pool.Ping(startup); err != nil; err = v.pool.Ping(startup) {
				if startup.Err() != nil {
					stop()
					t.Fatalf("cold PostgreSQL standby: %v", err)
				}
				time.Sleep(50 * time.Millisecond)
			}
			stop()
			args := claimProbeArgs(keys[trial*53%len(keys)], v.layout)
			if trial == 12 {
				probeColdClaimPlan(t, ctx, v.name, v.pool, v.lookup, args)
				continue
			}
			if trial%3 == 1 {
				cold[idx].singleRoundTrip = append(cold[idx].singleRoundTrip, probeColdClaimSingleRoundTrip(t, ctx, v.pool, v.lookup, args))
				continue
			}
			preparation, firstRead := probeColdClaimRead(t, ctx, v.pool, v.lookup, args)
			cold[idx].prepare = append(cold[idx].prepare, preparation)
			cold[idx].firstRead = append(cold[idx].firstRead, firstRead)
			cold[idx].total = append(cold[idx].total, preparation+firstRead)
		}
	}
	for i, v := range variants {
		t.Logf("%s cold prepare=%v first execution=%v total=%v single_round_trip=%v (independent restarts)",
			v.name, cold[i].prepare, cold[i].firstRead, cold[i].total, cold[i].singleRoundTrip)
	}
}

func probeColdClaimPlan(t *testing.T, ctx context.Context, name string, pool *pgxpool.Pool, lookup string, args []any) {
	t.Helper()
	var raw []byte
	if err := pool.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+lookup, args...).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var plan []struct {
		PlanningMS  float64 `json:"Planning Time"`
		ExecutionMS float64 `json:"Execution Time"`
		Planning    struct {
			Reads int `json:"Shared Read Blocks"`
		}
		Plan struct {
			Rows  float64 `json:"Actual Rows"`
			Reads int     `json:"Shared Read Blocks"`
		}
	}
	if err := json.Unmarshal(raw, &plan); err != nil || len(plan) != 1 || plan[0].Plan.Rows != 1 {
		t.Fatalf("%s cold explanation did not read the intended row: %s (%v)", name, raw, err)
	}
	sample := plan[0]
	t.Logf("%s cold PostgreSQL plan=%.3fms execute=%.3fms shared_read_blocks planning=%d execution=%d",
		name, sample.PlanningMS, sample.ExecutionMS, sample.Planning.Reads, sample.Plan.Reads)
}

func probeColdClaimRead(t *testing.T, ctx context.Context, pool *pgxpool.Pool, lookup string, args []any) (time.Duration, time.Duration) {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	const statement = "claim_probe_point"
	at := time.Now()
	if _, err := conn.Conn().Prepare(ctx, statement, lookup); err != nil {
		t.Fatal(err)
	}
	preparation := time.Since(at)
	at = time.Now()
	var stamp time.Time
	if err := conn.QueryRow(ctx, statement, args...).Scan(&stamp); err != nil {
		t.Fatal(err)
	}
	return preparation, time.Since(at)
}

// The unnamed extended protocol combines parse, bind and execute in one
// round trip. It tests whether a first lookup needs the named statement's
// extra preparation exchange while keeping the same schema and parameters.
func probeColdClaimSingleRoundTrip(t *testing.T, ctx context.Context, pool *pgxpool.Pool, lookup string, args []any) time.Duration {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	var stamp time.Time
	parameters := append([]any{pgx.QueryExecModeExec}, args...)
	at := time.Now()
	if err := conn.QueryRow(ctx, lookup, parameters...).Scan(&stamp); err != nil {
		t.Fatal(err)
	}
	return time.Since(at)
}

func requireClaimFixtureExec(t *testing.T, ctx context.Context, pool *pgxpool.Pool, statement string, cohort int) {
	t.Helper()
	if _, err := pool.Exec(ctx, statement, cohort); err != nil {
		t.Fatal(err)
	}
}

func probeClaimReaders(t *testing.T, ctx context.Context, name string, pool *pgxpool.Pool, lookup, retry string, keys []string, layout claimProbeLayout) {
	t.Helper()
	const readers, writers, perReader = 4, 2, 400
	config := pool.Config()
	config.MaxConns = readers + writers
	parallel, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer parallel.Close()
	connections := make([]*pgxpool.Conn, readers+writers)
	for i := range connections {
		conn, err := parallel.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		connections[i] = conn
		defer conn.Release()
	}
	lanes := make([][]time.Duration, readers)
	results := make(chan error, readers+writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker, conn := range connections {
		wg.Go(func() {

			select {
			case <-start:
			case <-ctx.Done():
				results <- ctx.Err()
				return
			}
			for n := range perReader {
				key := keys[(n*9+worker*23)%len(keys)]
				if n%5 == 0 {
					key = keys[n%8] // a small cohort of contended events
				}
				if worker < readers {
					at := time.Now()
					var stamp time.Time
					if err := conn.QueryRow(ctx, lookup, claimProbeArgs(key, layout)...).Scan(&stamp); err != nil {
						results <- err
						return
					}
					lanes[worker] = append(lanes[worker], time.Since(at))
					continue
				}
				tag, err := conn.Exec(ctx, retry, claimProbeArgs(key, layout)...)
				if err != nil || tag.RowsAffected() != 0 {
					results <- fmt.Errorf("a duplicate retry changed ledger state or failed: %v", err)
					return
				}
			}
			results <- nil
		})
	}
	at := time.Now()
	close(start)
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	var timings []time.Duration
	for _, lane := range lanes {
		timings = append(timings, lane...)
	}
	slices.Sort(timings)
	t.Logf("%s concurrent readers=%d retry_writers=%d elapsed=%v reads_per_second=%.0f p50=%v p95=%v p99=%v",
		name, readers, writers, time.Since(at), float64(len(timings))/time.Since(at).Seconds(),
		timings[len(timings)*50/100-1], timings[len(timings)*95/100-1], timings[len(timings)*99/100-1])
}

func claimProbeArgs(key string, layout claimProbeLayout) []any {
	if layout == claimProbeLegacy {
		return []any{key}
	}
	projection, _ := statdelta.ProjectionCode("profile_public_stats")
	if layout == claimProbeBinary {
		return []any{statdelta.EncodeEventKey(key), projection}
	}
	return []any{key, projection}
}
