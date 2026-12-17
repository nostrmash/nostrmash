package trust_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// This uses the same graph as the static comparison and its 80-voter turnover.
// The 256 edge changes run while counts are withheld and pages are applied.
func TestStagedQualificationLiveReplay(t *testing.T) {
	if os.Getenv("NOSTRMASH_QUALIFICATION_BENCH") != "1" {
		t.Skip("set NOSTRMASH_QUALIFICATION_BENCH=1 and TEST_DATABASE_URL to run the qualification experiment")
	}
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			_, pool, _ := setupTrustStore(t)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			populateQualificationBenchmarkGraph(t, ctx, pool)
			setupStagedQualification(t, ctx, pool)
			execBenchSQL(t, ctx, pool, `
				WITH old AS (
					SELECT lpad(to_hex(i),64,'0') AS pubkey FROM generate_series(0,9999,5) i
				), changed AS (
					SELECT id AS pubkey FROM events ORDER BY hashtextextended(id,42), id LIMIT 80
				)
				INSERT INTO qa_voters
				SELECT pubkey FROM (
					(SELECT pubkey FROM old EXCEPT SELECT pubkey FROM changed)
					UNION ALL
					(SELECT pubkey FROM changed EXCEPT SELECT pubkey FROM old)
				) AS electorate;
				WITH old_counts AS (
					SELECT e.followed_pubkey, count(*) AS n FROM follower_edges e
					JOIN (SELECT lpad(to_hex(i),64,'0') AS pubkey FROM generate_series(0,9999,5) i) v
					ON v.pubkey=e.follower_pubkey
					GROUP BY e.followed_pubkey
				)
				UPDATE profile_public_stats p SET trusted_follower_count=old_counts.n
				FROM old_counts WHERE p.pubkey=old_counts.followed_pubkey;
				ANALYZE qa_voters;
			`)
			writes := qualificationReplayChanges(t, ctx, pool)
			type committed struct {
				times []time.Duration
				err   error
			}
			writerDone := make(chan committed, 1)
			firstWrite := make(chan error, 1)
			publisher := openStagedQualification(t, ctx, pool)
			costs := recountBenchOutcome{}
			started := time.Now()
			publisher.rebuild(t, ctx, &costs)
			go func() {
				result := committed{times: make([]time.Duration, 0, len(writes))}
				for i, w := range writes {
					start := time.Now()
					err := changeStagedQualification(ctx, pool, w.author, w.target, w.add)
					if i == 0 {
						firstWrite <- err
					}
					if err != nil {
						result.err = err
						break
					}
					result.times = append(result.times, time.Since(start))
				}
				writerDone <- result
			}()
			if err := <-firstWrite; err != nil {
				t.Fatal(err)
			}
			var cursor string
			for i := 0; ; i++ {
				cursor = publisher.applyPage(t, ctx, cursor, 2000, &costs)
				if cursor == "" {
					break
				}
				if restart && i == 9 {
					publisher.disconnect(t)
					publisher = openStagedQualification(t, ctx, pool)
					publisher.rebuild(t, ctx, &costs)
					cursor = ""
				}
			}
			first := writes[0]
			one := int64(1)
			assertStagedQualification(t, ctx, pool, first.target, &one, nil)

			committedWrites := <-writerDone
			if committedWrites.err != nil || len(committedWrites.times) != len(writes) {
				t.Fatalf("committed %d/%d graph writes: %v", len(committedWrites.times), len(writes), committedWrites.err)
			}
			var transientBytes int64
			if err := pool.QueryRow(ctx, "SELECT pg_total_relation_size('qa_dirty') + pg_total_relation_size('qa_aggregate')").Scan(&transientBytes); err != nil {
				t.Fatal(err)
			}
			dirtyStarted := time.Now()
			numDirty := 0
			for i := 0; i < 32; i++ {
				page := publisher.dirtyPage(t, ctx, 64)
				if len(page.keys) == 0 {
					break
				}
				numDirty += len(page.keys)
				publisher.drainPage(t, ctx, page, &costs)
			}
			if !publisher.tryPublish(t, ctx) {
				t.Fatal("dirty drain did not converge within replay budget")
			}
			drain := time.Since(dirtyStarted)
			withheld := time.Since(started)
			var mismatches int
			if err := pool.QueryRow(ctx, `
				WITH oracle AS (
					SELECT fe.followed_pubkey,count(*) AS observed,count(v.pubkey) AS qualified
					FROM follower_edges fe LEFT JOIN qa_voters v ON v.pubkey=fe.follower_pubkey
					WHERE fe.follower_pubkey<>fe.followed_pubkey
					GROUP BY fe.followed_pubkey
				)
				SELECT count(*) FROM profile_public_stats p LEFT JOIN oracle o ON o.followed_pubkey=p.pubkey
				WHERE p.follower_count IS DISTINCT FROM coalesce(o.observed,0)
				   OR p.trusted_follower_count IS DISTINCT FROM coalesce(o.qualified,0)
			`).Scan(&mismatches); err != nil || mismatches != 0 {
				t.Fatalf("published counts disagree with oracle: %d (%v)", mismatches, err)
			}
			slices.Sort(committedWrites.times)
			p95 := committedWrites.times[(95*len(committedWrites.times)+99)/100-1]
			t.Logf("withheld=%s dirty targets=%d drain=%s writer p95=%s counted publisher WAL=%d max statement=%s shared blocks=%d temp blocks=%d transient bytes=%d",
				withheld, numDirty, drain, p95, costs.wal, costs.maximum, costs.shared, costs.temp, transientBytes)
		})
	}
}

type qualificationReplayEdge struct {
	author, target string
	add            bool
}

func qualificationReplayChanges(t *testing.T, ctx context.Context, pool *pgxpool.Pool) []qualificationReplayEdge {
	t.Helper()
	rows, err := pool.Query(ctx, `
		SELECT v.pubkey,e.followed_pubkey
		FROM qa_voters v JOIN LATERAL (
			SELECT followed_pubkey FROM follower_edges WHERE follower_pubkey=v.pubkey
			ORDER BY followed_pubkey LIMIT 1
		) e ON true
		ORDER BY hashtextextended(v.pubkey,97),v.pubkey LIMIT 128
	`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []qualificationReplayEdge
	for rows.Next() {
		var author, formerTarget string
		if err := rows.Scan(&author, &formerTarget); err != nil {
			t.Fatal(err)
		}
		// New targets outside the original graph have known zero baselines.
		// Pair a new follow with an actual removal from the original graph.
		target := fmt.Sprintf("%064x", 10000+len(out)/2)
		out = append(out, qualificationReplayEdge{author, target, true}, qualificationReplayEdge{author, formerTarget, false})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}
