package read

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// Match the demand-limited binary seeks on the established text indexes.
// This query is limited to the benchmark comparison.
func textFollowersPrefixSeek(target string, count int, cursor *readmodel.FollowerCursor) (string, []any) {
	const selectText = "SELECT follower_pubkey, source_event_id, contact_list_created_at FROM follower_edges WHERE followed_pubkey=$1"
	const order = " ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey ASC"
	query := "WITH same_source AS MATERIALIZED (" + selectText +
		" AND contact_list_created_at=$2 AND source_event_id=$3 AND follower_pubkey>$4" + order + " LIMIT $5), " +
		"same_time AS MATERIALIZED (" + selectText +
		" AND contact_list_created_at=$2 AND source_event_id<$3" + order + " LIMIT ($5-(SELECT count(*) FROM same_source))), " +
		"older_time AS MATERIALIZED (" + selectText + " AND contact_list_created_at<$2" + order +
		" LIMIT ($5-(SELECT count(*) FROM same_source)-(SELECT count(*) FROM same_time))) " +
		`SELECT json_build_object('follower_pubkey', follower_pubkey,
	  'source_event_id', source_event_id, 'contact_list_created_at', contact_list_created_at)::text,
	  contact_list_created_at, source_event_id, follower_pubkey
	  FROM (SELECT * FROM same_source UNION ALL SELECT * FROM same_time UNION ALL SELECT * FROM older_time) candidates` + order
	return query, []any{target, cursor.ContactListCreatedAt, cursor.SourceEventID, cursor.FollowerPubkey, count}
}

// This test restarts only a dedicated hosted service and evicts that runner's
// filesystem cache. It never uses a local or production database.
func TestBinaryFollowersPageHostedColdAndConcurrent(t *testing.T) {
	container := os.Getenv("NOSTRMASH_HOSTED_GRAPH_POSTGRES")
	if container == "" {
		t.Skip("requires the dedicated hosted graph qualification job")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("RUNNER_ENVIRONMENT") != "github-hosted" ||
		!regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(container) {
		t.Fatal("cold graph qualification requires an isolated GitHub-hosted Docker service")
	}
	const size = 32768
	fixture, target := seedBinaryCursorFixture(t, size)
	// Prevent the isolated service's auto-analyze from warming one of the
	// relations after restart, and measure both with current statistics.
	if _, err := fixture.Exec(t.Context(), `ALTER TABLE follower_edges SET (autovacuum_enabled=false);
		ALTER TABLE follower_edges_binary SET (autovacuum_enabled=false);
		ANALYZE follower_edges; ANALYZE follower_edges_binary;`); err != nil {
		t.Fatal(err)
	}
	cfg := fixture.Config()
	fixture.Close()
	ctx := t.Context()
	type page struct {
		rows []json.RawMessage
		next *readmodel.FollowerCursor
	}
	cursorAt := func(i int) *readmodel.FollowerCursor {
		pivot := fmt.Sprintf("%064x", size/3+i*112)
		return &readmodel.FollowerCursor{ContactListCreatedAt: 10, SourceEventID: pivot, FollowerPubkey: pivot}
	}
	open := func(limit int32) *pgxpool.Pool {
		t.Helper()
		config := cfg.Copy()
		config.MaxConns = limit
		pool, err := pgxpool.NewWithConfig(ctx, config)
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(20 * time.Second)
		for {
			if err := pool.Ping(ctx); err == nil {
				return pool
			} else if time.Now().After(deadline) {
				pool.Close()
				t.Fatal(err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	command := func(program string, args ...string) {
		t.Helper()
		child, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		if out, err := exec.CommandContext(child, program, args...).CombinedOutput(); err != nil {
			t.Fatalf("hosted fixture %s failed: %v: %s", program, err, out)
		}
	}
	const pageSize = 64
	type preparedPage struct {
		query string
		args  []any
	}
	prepare := func(cursor *readmodel.FollowerCursor, lane int) preparedPage {
		if lane == 1 {
			query, args, ok := binaryFollowersPageQuery(target, pageSize+1, cursor)
			if !ok {
				panic("synthetic binary cursor is invalid")
			}
			return preparedPage{query, args}
		}
		query, args := textFollowersPrefixSeek(target, pageSize+1, cursor)
		return preparedPage{query, args}
	}
	var cold, concurrent [2][]time.Duration
	for cycle := range 24 {
		var pair [2]page
		for _, lane := range []int{cycle % 2, 1 - cycle%2} {
			command("docker", "restart", "--time", "3", container)
			pool := open(1)
			if _, err := pool.Exec(ctx, "SET track_io_timing=on"); err != nil {
				pool.Close()
				t.Fatal(err)
			}
			table := []string{"follower_edges", "follower_edges_binary"}[lane]
			readBlocks := func() int64 {
				t.Helper()
				var blocks int64
				if err := pool.QueryRow(ctx, `SELECT coalesce(heap_blks_read,0)+coalesce(idx_blks_read,0)
					FROM pg_statio_user_tables WHERE schemaname=current_schema() AND relname=$1`, table).Scan(&blocks); err != nil {
					pool.Close()
					t.Fatal(err)
				}
				return blocks
			}
			before := readBlocks()
			readIO := func() (int64, float64) {
				t.Helper()
				var bytes int64
				var milliseconds float64
				if _, err := pool.Exec(ctx, "SELECT pg_stat_force_next_flush(); SELECT pg_stat_clear_snapshot()"); err != nil {
					pool.Close()
					t.Fatal(err)
				}
				if err := pool.QueryRow(ctx, `SELECT coalesce(sum(read_bytes),0)::bigint, coalesce(sum(read_time),0)
					FROM pg_stat_get_backend_io(pg_backend_pid()) WHERE object='relation'`).Scan(&bytes, &milliseconds); err != nil {
					pool.Close()
					t.Fatal(err)
				}
				return bytes, milliseconds
			}
			bytesBefore, millisecondsBefore := readIO()
			command("sudo", "sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches")
			reader := New(pool)
			sample := prepare(cursorAt(cycle), lane)
			started := time.Now()
			rows, next, err := reader.readFollowersPage(ctx, sample.query, sample.args, pageSize)
			wall := time.Since(started)
			cold[lane] = append(cold[lane], wall)
			if err != nil || len(rows) != 64 || next == nil {
				pool.Close()
				t.Fatalf("cold graph page lane=%d rows=%d: %v", lane, len(rows), err)
			}
			bytesAfter, millisecondsAfter := readIO()
			blocks := readBlocks() - before
			if blocks <= 0 || bytesAfter <= bytesBefore || millisecondsAfter <= millisecondsBefore {
				pool.Close()
				t.Fatalf("cold graph lane %d reported no measurable relation read: blocks=%d bytes=%d io_ms=%.3f", lane,
					blocks, bytesAfter-bytesBefore, millisecondsAfter-millisecondsBefore)
			}
			t.Logf("cold attribution cycle=%d lane=%d wall=%s heap_and_index_blocks=%d backend_relation_bytes=%d backend_relation_read_ms=%.3f",
				cycle, lane, wall, blocks, bytesAfter-bytesBefore, millisecondsAfter-millisecondsBefore)
			pool.Close()
			pair[lane] = page{rows, next}
		}
		if !reflect.DeepEqual(pair[0], pair[1]) {
			t.Fatalf("cold page and cursor disagree at cycle %d", cycle)
		}
	}

	pool := open(8)
	defer pool.Close()
	reader := New(pool)
	type result struct {
		latency [2][]time.Duration
		err     error
	}
	results := make(chan result, 8)
	var workers sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		workers.Go(func() {
			var output result
			defer func() { results <- output }()
			for i := 0; i < 16; i++ {
				var pair [2]page
				for _, lane := range []int{(worker + i) % 2, 1 - (worker+i)%2} {
					sample := prepare(cursorAt(worker*16+i), lane)
					started := time.Now()
					rows, next, err := reader.readFollowersPage(ctx, sample.query, sample.args, pageSize)
					output.latency[lane] = append(output.latency[lane], time.Since(started))
					if err != nil || len(rows) != 64 || next == nil {
						output.err = fmt.Errorf("concurrent page lane=%d rows=%d: %v", lane, len(rows), err)
						return
					}
					pair[lane] = page{rows, next}
				}
				if !reflect.DeepEqual(pair[0], pair[1]) {
					output.err = fmt.Errorf("concurrent cursor mismatch at worker %d page %d", worker, i)
					return
				}
			}
		})
	}
	workers.Wait()
	close(results)
	for output := range results {
		if output.err != nil {
			t.Fatal(output.err)
		}
		for lane := range concurrent {
			concurrent[lane] = append(concurrent[lane], output.latency[lane]...)
		}
	}
	// Verify the equal-shape lanes agree with the historical reader as
	// well as with each other at the selected deep cursor.
	pivot := cursorAt(124)
	current, currentArgs := textFollowersPageQuery(target, pageSize+1, pivot)
	text := prepare(pivot, 0)
	binary := prepare(pivot, 1)
	rows, next, err := reader.readFollowersPage(ctx, current, currentArgs, pageSize)
	if err != nil {
		t.Fatal(err)
	}
	textRows, textNext, err := reader.readFollowersPage(ctx, text.query, text.args, pageSize)
	if err != nil || !reflect.DeepEqual(page{rows, next}, page{textRows, textNext}) {
		t.Fatalf("matched seek diverged from the legacy cursor: %v", err)
	}
	for _, query := range []struct {
		name, text string
		args       []any
	}{{"text-original", current, currentArgs}, {"text-prefix-seeks", text.query, text.args}, {"binary-prefix-seeks", binary.query, binary.args}} {
		rows, err := pool.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS, SETTINGS, COSTS OFF, TIMING OFF) "+query.text, query.args...)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			t.Logf("plan %s %s", query.name, line)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
	}

	for lane := range cold {
		for _, sample := range []struct {
			label   string
			latency []time.Duration
		}{{"cold", cold[lane]}, {"eight concurrent readers", concurrent[lane]}} {
			slices.Sort(sample.latency)
			n := len(sample.latency)
			t.Logf("%s lane=%d n=%d p50=%s p95=%s max=%s", sample.label, lane, n,
				sample.latency[n/2], sample.latency[(n*95-1)/100], sample.latency[n-1])
		}
	}
}
