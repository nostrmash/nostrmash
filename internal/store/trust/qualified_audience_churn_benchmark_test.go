package trust_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/store/trust"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

const qualificationHotList = 4096

// BenchmarkQualifiedAudiencePublisherChurn measures a second generation over a
// wide graph. All authors share a hub and have distinct non-hub targets. The
// sparse case removes a high-degree voter and the dense case removes a quarter
// of the electorate. The changes use the actual moderation invalidation path.
func BenchmarkQualifiedAudiencePublisherChurn(b *testing.B) {
	const voters = 512
	const ordinaryDegree = 192
	for _, scenario := range []struct {
		name    string
		removed int
	}{
		{"one_high_degree_voter", 1},
		{"quarter_of_voters", voters / 4},
	} {
		b.Run(scenario.name, func(b *testing.B) {
			ctx, pool, s := setupWideQualificationFixture(b, voters, ordinaryDegree)
			first, err := s.AdvanceQualifiedAudience(ctx)
			if err != nil || first.Phase != "ready" {
				b.Fatalf("initial publication = %#v/%v", first, err)
			}
			var pin, aggregate time.Duration
			var pending time.Duration
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				if i%2 == 0 {
					if _, err := pool.Exec(ctx, `
						INSERT INTO spam_accounts(pubkey)
						SELECT lpad(i::text,64,'a') FROM generate_series(1,$1::integer) i
						WHERE CASE WHEN $2::integer = 1 THEN i=1 ELSE i%4=0 END
					`, voters, scenario.removed); err != nil {
						b.Fatal(err)
					}
				} else if _, err := pool.Exec(ctx, `DELETE FROM spam_accounts`); err != nil {
					b.Fatal(err)
				}
				supersededAt := time.Now()
				status, count := benchmarkQualificationHub(b, ctx, pool)
				if status != "pending" || count != nil {
					b.Fatalf("superseded generation = %s/%v", status, count)
				}
				b.StartTimer()
				progress, err := s.AdvanceQualifiedAudience(ctx)
				b.StopTimer()
				pending += time.Since(supersededAt)
				if err != nil || progress.Phase != "ready" || progress.Generation != int64(i+2) {
					b.Fatalf("republished = %#v/%v, want ready generation %d", progress, err, i+2)
				}
				pin += progress.Electorate
				aggregate += progress.Aggregation
				wantCount := int64(voters)
				if i%2 == 0 {
					wantCount -= int64(scenario.removed)
				}
				status, count = benchmarkQualificationHub(b, ctx, pool)
				if status != "ready" || count == nil || *count != wantCount {
					b.Fatalf("republished hub = %s/%v, want ready/%d", status, count, wantCount)
				}
			}
			b.ReportMetric(float64(qualificationHotList+(voters-1)*ordinaryDegree+1), "targets/fixture")
			b.ReportMetric(float64(pin.Nanoseconds())/float64(b.N), "ns/pin")
			b.ReportMetric(float64(aggregate.Nanoseconds())/float64(b.N), "ns/aggregate")
			b.ReportMetric(float64(pending.Nanoseconds())/float64(b.N), "ns/withheld")
		})
	}
}

// BenchmarkQualifiedAudienceWriterPath compares the same high-degree list
// replacement with no qualification triggers, a disabled publisher, and an
// active publisher. Dirty-target drain is reported separately from write time.
func BenchmarkQualifiedAudienceWriterPath(b *testing.B) {
	for _, phase := range []string{"without_qualification_triggers", "disabled", "ready"} {
		b.Run(phase, func(b *testing.B) {
			ctx, pool, s := setupWideQualificationFixture(b, 64, 16)
			switch phase {
			case "without_qualification_triggers":
				if _, err := pool.Exec(ctx, `
					ALTER TABLE follower_edges
						DISABLE TRIGGER qualified_audience_edges_insert,
						DISABLE TRIGGER qualified_audience_edges_delete,
						DISABLE TRIGGER qualified_audience_edges_update,
						DISABLE TRIGGER qualified_audience_edges_truncate
				`); err != nil {
					b.Fatal(err)
				}
			case "ready":
				progress, err := s.AdvanceQualifiedAudience(ctx)
				if err != nil || progress.Phase != "ready" {
					b.Fatalf("initial publication = %#v/%v", progress, err)
				}
			}
			var drain time.Duration
			var dirtyTargets, slices int
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				replaceWideQualificationList(b, ctx, pool, (i+1)%2)
				b.StopTimer()
				if phase == "ready" {
					start := time.Now()
					drained, drainSlices := drainQualificationWriterFixture(b, ctx, pool, s)
					drain += time.Since(start)
					dirtyTargets += drained
					slices += drainSlices
				}
				b.StartTimer()
			}
			b.StopTimer()
			b.ReportMetric(qualificationHotList+1, "list-edges")
			if phase == "ready" {
				b.ReportMetric(float64(dirtyTargets)/float64(b.N), "dirty-targets/op")
				b.ReportMetric(float64(slices)/float64(b.N), "slices/drain")
				b.ReportMetric(float64(drain.Nanoseconds())/float64(b.N), "ns/drain")
			}
		})
	}
}

func setupWideQualificationFixture(b *testing.B, voters, ordinaryDegree int) (context.Context, *pgxpool.Pool, *trust.Trust) {
	b.Helper()
	ctx := b.Context()
	pool := dbtest.SetupSchemaPool(b, ctx, dbtest.DatabaseURL(b, "qualification_wide"), "qualification_wide")
	derivationbootstrap.MustMigrate(b, ctx, pool, "test-v1")
	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops)
		SELECT lpad(i::text,64,'a'), CASE WHEN i=1 THEN 0 ELSE 1 END, i=1,
			CASE WHEN i=1 THEN 0 ELSE 1 END
		FROM generate_series(1,$1::integer) i
	`, voters); err != nil {
		b.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_seeds(pubkey) SELECT pubkey FROM trust_graph_snapshot WHERE is_seed;
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		SELECT pubkey,pubkey,100,3,'sig','','{}'::jsonb FROM trust_graph_snapshot
	`); err != nil {
		b.Fatal(err)
	}
	// Keep fixture construction under the production per-backend temp limit.
	for start := 1; start <= voters; start += 256 {
		if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT CASE WHEN j=0 THEN lpad('0',64,'b') ELSE lpad((i*10000+j)::text,64,'b') END,
			lpad(i::text,64,'a'),lpad(i::text,64,'a'),100,1
		FROM generate_series($4::integer,$1::integer) i
		CROSS JOIN LATERAL generate_series(0,CASE WHEN i=1 THEN $2::integer ELSE $3::integer END) j
	`, min(voters, start+255), qualificationHotList, ordinaryDegree, start); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `ANALYZE follower_edges; ANALYZE trust_graph_snapshot`); err != nil {
		b.Fatal(err)
	}
	return ctx, pool, trust.New(pool)
}

func benchmarkQualificationHub(b *testing.B, ctx context.Context, pool *pgxpool.Pool) (string, *int64) {
	b.Helper()
	var status string
	var count *int64
	if err := pool.QueryRow(ctx, `
		SELECT status,follower_count FROM read_qualified_follower_count(lpad('0',64,'b'),true)
	`).Scan(&status, &count); err != nil {
		b.Fatal(err)
	}
	return status, count
}

func replaceWideQualificationList(b *testing.B, ctx context.Context, pool *pgxpool.Pool, offset int) {
	b.Helper()
	source := strings.Repeat("a", 63) + "1"
	tx, err := pool.Begin(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `DELETE FROM follower_edges WHERE follower_pubkey=$1`, source); err != nil {
		b.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT CASE WHEN j=0 THEN lpad('0',64,'b') ELSE lpad((10000+j+$3::integer)::text,64,'b') END,
			$1,$1,100,1
		FROM generate_series(0,$2::integer) j
	`, source, qualificationHotList, offset); err != nil {
		b.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		b.Fatal(err)
	}
}

func drainQualificationWriterFixture(b *testing.B, ctx context.Context, pool *pgxpool.Pool, s *trust.Trust) (int, int) {
	b.Helper()
	const dirtyTargets = qualificationHotList + 2
	var drained int
	for slice := 1; slice <= 16; slice++ {
		progress, err := s.AdvanceQualifiedAudience(ctx)
		if err != nil || progress.Phase != "ready" {
			b.Fatalf("drain progress = %#v/%v", progress, err)
		}
		drained += progress.Reconciled
		if drained == dirtyTargets {
			status, count := benchmarkQualificationHub(b, ctx, pool)
			if status != "ready" || count == nil || *count != 64 {
				b.Fatalf("drained hub = %s/%v, want ready/64", status, count)
			}
			return drained, slice
		}
	}
	b.Fatalf("drained %d dirty targets, want %d", drained, dirtyTargets)
	return 0, 0
}
