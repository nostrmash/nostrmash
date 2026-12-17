package trust

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

// Compare the real PostgreSQL-only worker jobs on matching fixtures. The mode
// subtests seed and clean up separately so only one large edge copy exists.
func TestRuntime_DegreeSkewedRankingPostgres(t *testing.T) {
	scaleEnv := os.Getenv("NOSTRMASH_RANK_BENCH_POSTGRES")
	if scaleEnv == "" {
		t.Skip("set NOSTRMASH_RANK_BENCH_POSTGRES to an isolated fixture scale between 1 and 8")
	}
	scale, err := strconv.Atoi(scaleEnv)
	if err != nil || scale < 1 || scale > 8 {
		t.Fatalf("invalid NOSTRMASH_RANK_BENCH_POSTGRES scale %q", scaleEnv)
	}
	singlePath := os.Getenv("NOSTRMASH_RANK_BENCH_POSTGRES_PATH")
	if singlePath != "" && singlePath != "reference" && singlePath != "compact" {
		t.Fatalf("invalid NOSTRMASH_RANK_BENCH_POSTGRES_PATH %q", singlePath)
	}
	if os.Getenv("TEST_DATABASE_URL") == "" {
		t.Fatal("the lifecycle benchmark requires a disposable TEST_DATABASE_URL")
	}
	var reference []postgresRankResult
	for _, mode := range []struct {
		name    string
		compact bool
	}{{"reference", false}, {"compact", true}} {
		if singlePath != "" && singlePath != mode.name {
			continue
		}
		t.Run(mode.name, func(t *testing.T) {
			// A 3.4M-edge hosted run spent 269s building the indexed fixture.
			// Give setup its own ceiling so its elapsed time cannot truncate a
			// worker lifecycle or improve its measured runtime.
			setupCtx, cancelSetup := context.WithTimeout(t.Context(), 6*time.Minute)
			defer cancelSetup()
			setupStarted := time.Now()
			pool := setupTrustRuntimePool(t, setupCtx)
			nodes, edges := seedPostgresRankBenchmark(t, setupCtx, pool, scale)
			cancelSetup()
			t.Logf("%s fixture setup duration=%s", mode.name, time.Since(setupStarted))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
			defer cancel()
			r := NewRuntime(pool, false, true).WithSeedTeleport(true).WithCompactRanking(mode.compact)
			queue := jobs.NewQueue(pool)
			for cycle := 1; cycle <= 3; cycle++ {
				before := postgresRankStageSamples(t)
				started := time.Now()
				run, err := r.TriggerGlobalRun(ctx)
				if err != nil {
					t.Fatal(err)
				}
				syncTime := runPostgresRankingJob(t, ctx, r, queue, jobs.JobTypeTrustSyncGraphRedis)
				current, err := r.GetRun(ctx, run.ID)
				if err != nil || current.InputFollowerEdges != edges || current.RedisSnapshotRef == nil || *current.RedisSnapshotRef != "postgres-only" {
					t.Fatalf("sync failed to count the PostgreSQL graph: %+v (%v)", current, err)
				}
				computeTime := runPostgresRankingJob(t, ctx, r, queue, jobs.JobTypeTrustComputeGlobalScore)
				promoteTime := runPostgresRankingJob(t, ctx, r, queue, jobs.JobTypeTrustPromoteRun)
				total := time.Since(started)
				after := postgresRankStageSamples(t)
				stageNames := []string{"legacy_adjacency", "legacy_weights", "reference_rank"}
				if mode.compact {
					stageNames = []string{"compact_postgres_scan", "compact_adjacency", "compact_rank"}
				}
				t.Logf("%s cycle %d: %d nodes %d edges, sync/count=%s compute+stage=%s promote+recount=%s total=%s",
					mode.name, cycle, nodes, edges, syncTime, computeTime, promoteTime, total)
				for _, stage := range append(stageNames, "score_staging", "score_publication", "recount_after_publication") {
					stageBefore, stageAfter := before[stage], after[stage]
					if stageAfter.count != stageBefore.count+1 {
						t.Fatalf("missing successful %s stage for %s cycle %d", stage, mode.name, cycle)
					}
					t.Logf("%s cycle %d %s duration=%s heap_sample_bytes=%d", mode.name, cycle, stage,
						time.Duration((stageAfter.seconds-stageBefore.seconds)*float64(time.Second)), stageAfter.heapBytes)
				}

				ranked := checkPostgresRankBenchmark(t, ctx, pool, r, run.ID, nodes, edges)
				t.Logf("%s cycle %d rank_digest=%x", mode.name, cycle, postgresRankDigest(ranked))
				if reference == nil {
					reference = ranked
				} else if !slices.Equal(ranked, reference) {
					t.Fatalf("%s cycle %d changed published score bits or rank order", mode.name, cycle)
				}
			}
		})
	}
}

func seedPostgresRankBenchmark(t *testing.T, ctx context.Context, pool *pgxpool.Pool, scale int) (int, int64) {
	t.Helper()
	nodes := 10_000 * scale
	execPostgresRankBenchmark(t, ctx, pool, `
		INSERT INTO events (id,pubkey,kind,created_at,sig,content,raw_json)
		SELECT key,key,3,0,'benchmark','','{}'
		FROM (SELECT lpad(to_hex(i),64,'0') AS key FROM generate_series(0,$1::integer-1) i) keys
	`, nodes)
	tag, err := pool.Exec(ctx, `
		WITH authors AS (
			SELECT i,i / 1000 AS community,
				CASE WHEN i % 1000 < 20 THEN 1000
				     WHEN i % 1000 < 100 THEN 192
				     WHEN i % 1000 < 400 THEN 24 ELSE 0 END AS degree
			FROM generate_series(0,$1::integer-1) i
		), pairs AS (
			SELECT i,community*1000 + ((i+j) % 1000) AS peer
			FROM authors JOIN LATERAL generate_series(1,degree-1) j ON true
			UNION ALL
			SELECT i,((community+1) % ($1::integer/1000))*1000 + (i % 32)
			FROM authors WHERE degree > 0
		)
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT lpad(to_hex(peer),64,'0'),lpad(to_hex(i),64,'0'),lpad(to_hex(i),64,'0'),0,1
		FROM pairs
	`, nodes)
	if err != nil {
		t.Fatal(err)
	}
	execPostgresRankBenchmark(t, ctx, pool, `
		INSERT INTO trust_seeds(pubkey,is_active)
		SELECT lpad(to_hex(i),64,'0'),true FROM generate_series(0,$1::integer-1,$1::integer/20) i
	`, nodes)
	execPostgresRankBenchmark(t, ctx, pool, `
		INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed)
		SELECT lpad(to_hex(i),64,'0'),CASE WHEN i % ($1::integer/20)=0 THEN 0 ELSE 3 END,i % ($1::integer/20)=0
		FROM generate_series(0,$1::integer-1,5) i
	`, nodes)
	execPostgresRankBenchmark(t, ctx, pool, `
		CREATE TABLE rank_bench_expected AS
		SELECT e.followed_pubkey AS pubkey,count(*) AS observed,count(s.pubkey) AS qualified
		FROM follower_edges e LEFT JOIN trust_graph_snapshot s ON s.pubkey=e.follower_pubkey
		GROUP BY e.followed_pubkey;
		INSERT INTO profile_public_stats(pubkey,follower_count,derivation_version)
		SELECT pubkey,observed,1 FROM rank_bench_expected;
		ANALYZE follower_edges;
		ANALYZE trust_graph_snapshot;
		ANALYZE profile_public_stats;
	`)
	var graphBytes, indexBytes int64
	if err := pool.QueryRow(ctx, "SELECT pg_total_relation_size('follower_edges'), pg_indexes_size('follower_edges')").Scan(&graphBytes, &indexBytes); err != nil {
		t.Fatal(err)
	}
	edges := tag.RowsAffected()
	if edges != int64(425_600*scale) {
		t.Fatalf("fixture inserted %d edges at scale %d", edges, scale)
	}
	t.Logf("one disposable graph copy uses %d bytes including %d index bytes", graphBytes, indexBytes)
	return nodes, edges
}

func execPostgresRankBenchmark(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, query, args...); err != nil {
		t.Fatal(err)
	}
}

func runPostgresRankingJob(t *testing.T, ctx context.Context, r *Runtime, queue *jobs.Queue, jobType string) time.Duration {
	t.Helper()
	started := time.Now()
	const worker = "trust-lifecycle-benchmark"
	job := claimSingleTrustJob(t, ctx, queue, worker, jobType)
	if err := r.ProcessJob(ctx, job); err != nil {
		t.Fatal(err)
	}
	if err := queue.CompleteJob(ctx, job.ID, worker); err != nil {
		t.Fatal(err)
	}
	return time.Since(started)
}

type postgresRankResult struct {
	pubkey string
	rank   int64
	score  uint64
}

func checkPostgresRankBenchmark(t *testing.T, ctx context.Context, pool *pgxpool.Pool, r *Runtime, runID int64, nodes int, edges int64) []postgresRankResult {
	t.Helper()
	run, err := r.GetRun(ctx, runID)
	if err != nil || run.Status != RunStatusSucceeded || run.ScoreRowsPublished != int64(nodes) || run.InputFollowerEdges != edges {
		t.Fatalf("incomplete ranked generation: %+v (%v)", run, err)
	}
	var staged, latest, mismatches int
	if err := pool.QueryRow(ctx, `
		SELECT
		  (SELECT count(*) FROM trust_scores_global_stage WHERE run_id=$1),
		  (SELECT count(*) FROM trust_pubkeys_latest WHERE source_run_id=$1 AND rank IS NOT NULL),
		  (SELECT count(*) FROM rank_bench_expected a
		   FULL JOIN profile_public_stats p USING(pubkey)
		   WHERE p.follower_count IS DISTINCT FROM a.observed
		      OR p.trusted_follower_count IS DISTINCT FROM a.qualified)
	`, runID).Scan(&staged, &latest, &mismatches); err != nil || staged != 0 || latest != nodes || mismatches != 0 {
		t.Fatalf("stage=%d latest=%d audience mismatches=%d (%v)", staged, latest, mismatches, err)
	}
	rows, err := pool.Query(ctx, "SELECT pubkey, rank, score FROM trust_scores_global WHERE run_id=$1 ORDER BY rank", runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	ranked := make([]postgresRankResult, 0, nodes)
	for rows.Next() {
		var row postgresRankResult
		var score float64
		if err := rows.Scan(&row.pubkey, &row.rank, &score); err != nil {
			t.Fatal(err)
		}
		row.score = math.Float64bits(score)
		ranked = append(ranked, row)
	}
	if err := rows.Err(); err != nil || len(ranked) != nodes {
		t.Fatalf("published %d rows, want %d (%v)", len(ranked), nodes, err)
	}
	return ranked
}

func postgresRankDigest(ranking []postgresRankResult) []byte {
	digest := sha256.New()
	var fields [binary.MaxVarintLen64 + 8]byte
	for _, row := range ranking {
		n := binary.PutVarint(fields[:], row.rank)
		binary.BigEndian.PutUint64(fields[n:], row.score)
		_, _ = digest.Write([]byte(row.pubkey))
		_, _ = digest.Write(fields[:n+8])
	}
	return digest.Sum(nil)
}

type postgresRankStageSample struct {
	count     uint64
	seconds   float64
	heapBytes int64
}

func postgresRankStageSamples(t *testing.T) map[string]postgresRankStageSample {
	t.Helper()
	resp := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(resp, httptest.NewRequest("GET", "/metrics", nil))
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	samples := make(map[string]postgresRankStageSample)
	for _, name := range []string{"nostrmash_trust_compute_stage_duration_seconds", "nostrmash_trust_compute_stage_heap_bytes"} {
		for _, metric := range families[name].GetMetric() {
			var stage, outcome string
			for _, label := range metric.GetLabel() {
				switch label.GetName() {
				case "stage":
					stage = label.GetValue()
				case "outcome":
					outcome = label.GetValue()
				}
			}
			sample := samples[stage]
			if outcome == "success" {
				sample.count = metric.GetHistogram().GetSampleCount()
				sample.seconds = metric.GetHistogram().GetSampleSum()
			}
			if metric.GetGauge() != nil {
				sample.heapBytes = int64(metric.GetGauge().GetValue())
			}
			samples[stage] = sample
		}
	}
	return samples
}
