package trust_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// BenchmarkQualifiedAudiencePublisherConcurrentChurn replays sustained set-based
// list replacements during a new staged publication. Run it with -benchtime=1x
// against disposable PostgreSQL. It reconciles the final output to a full oracle.
func BenchmarkQualifiedAudiencePublisherConcurrentChurn(b *testing.B) {
	const writers = 4
	const replacements = 128
	for i := 0; i < b.N; i++ {
		ctx, pool, publisher := setupWideQualificationFixture(b, 4096, 192)
		initial, err := publisher.AdvanceQualifiedAudience(ctx)
		if err != nil || initial.Phase != "ready" {
			b.Fatalf("initial: %+v %v", initial, err)
		}
		if _, err = pool.Exec(ctx, `INSERT INTO spam_accounts(pubkey) SELECT lpad(i::text,64,'a') FROM generate_series(4,4096,4) i`); err != nil {
			b.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
		defer cancel()
		start := time.Now()
		type writerOutcome struct {
			durations []time.Duration
			err       error
		}
		type firstSlice struct {
			phase   string
			elapsed time.Duration
			rows    int
			err     error
		}
		first := make(chan firstSlice, 1)
		responses := make(chan writerOutcome, writers)
		go func() {
			progress, err := publisher.AdvanceQualifiedAudience(ctx)
			first <- firstSlice{progress.Phase, time.Since(start), progress.Reconciled, err}
		}()
		for _, source := range []int{2, 3, 5, 6} {
			go func(source int) {
				out := writerOutcome{durations: make([]time.Duration, 0, replacements)}
				for i := 0; i < replacements; i++ {
					p := time.Now()
					if out.err = qualificationSustainedWrite(ctx, pool, source, 1000*(i%2)); out.err != nil {
						break
					}
					out.durations = append(out.durations, time.Since(p))
					time.Sleep(60 * time.Millisecond)
				}
				responses <- out
			}(source)
		}
		firstResult := <-first
		if firstResult.err != nil {
			b.Fatal(firstResult.err)
		}
		var afterFirst int
		if err = pool.QueryRow(ctx, `SELECT count(*) FROM qualified_audience_dirty_targets`).Scan(&afterFirst); err != nil {
			b.Fatal(err)
		}
		all := make([]time.Duration, 0, writers*replacements)
		completedWriters := 0
		drained := firstResult.rows
		var drainPasses, drainDuringWrites int
		for ; drainPasses < 160; drainPasses++ {
			select {
			case out := <-responses:
				if out.err != nil {
					b.Fatal(out.err)
				}
				completedWriters++
				all = append(all, out.durations...)
			case <-ctx.Done():
				b.Fatal(ctx.Err())
			default:
			}
			result, err := publisher.AdvanceQualifiedAudience(ctx)
			if err != nil {
				b.Fatal(err)
			}
			drained += result.Reconciled
			if completedWriters < writers {
				drainDuringWrites += result.Reconciled
			}
			if completedWriters == writers && result.Phase == "ready" && result.Reconciled == 0 {
				break
			}
			time.Sleep(45 * time.Millisecond)
		}
		if drainPasses == 160 || len(all) != writers*replacements {
			b.Fatalf("dirty queue did not converge after %d writes and %d slices", len(all), drainPasses)
		}
		elapsed := time.Since(start)
		// Partition both inputs identically, including extra keys. Keep the
		// full oracle within the per-backend temporary storage budget.
		for bucket := range 8 {
			var mismatches int
			if err = pool.QueryRow(ctx, `WITH expected AS (SELECT followed_pubkey AS pubkey,count(*) AS n FROM follower_edges e JOIN qualified_audience_voters v ON v.pubkey=e.follower_pubkey WHERE (hashtext(followed_pubkey)&7)=$1 GROUP BY followed_pubkey),
 actual AS (SELECT pubkey,follower_count FROM qualified_audience_counts WHERE (hashtext(pubkey)&7)=$1)
 SELECT count(*) FROM expected FULL JOIN actual c USING (pubkey) WHERE COALESCE(expected.n,0)<>COALESCE(c.follower_count,0)`, bucket).Scan(&mismatches); err != nil || mismatches != 0 {
				b.Fatalf("oracle partition %d mismatches=%d err=%v", bucket, mismatches, err)
			}
		}
		slices.Sort(all)
		p95 := all[(95*len(all)+99)/100-1]
		b.Logf("first=%s after %s; completed=%d writer p95=%s max=%s dirty after first slice=%d reconciled=%d concurrent drain=%d drain passes=%d ready=%s exact oracle",
			firstResult.phase, firstResult.elapsed, len(all), p95, all[len(all)-1], afterFirst, drained, drainDuringWrites, drainPasses, elapsed)
	}
}

func qualificationSustainedWrite(ctx context.Context, pool *pgxpool.Pool, source, offset int) error {
	pubkey := strings.Repeat("a", 63) + fmt.Sprint(source)
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err = tx.Exec(ctx, `DELETE FROM follower_edges WHERE follower_pubkey=$1`, pubkey); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
 SELECT CASE WHEN j=0 THEN lpad('0',64,'b') ELSE lpad(($2::integer*10000+j+$3::integer)::text,64,'b') END,$1,$1,100,1 FROM generate_series(0,192) j`, pubkey, source, offset); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
