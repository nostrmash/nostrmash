package trust_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/store/trust"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

// BenchmarkQualifiedAudiencePublisherLifecycle measures the runtime publisher
// from electorate pinning through readiness, including its durable phase
// transactions. Keep the fixture disposable and use -benchtime=1x on the
// larger case. Edge degree is skewed and a single hub has one edge per voter.
func BenchmarkQualifiedAudiencePublisherLifecycle(b *testing.B) {
	for _, voters := range []int{512, 8192} {
		b.Run(fmt.Sprintf("voters_%d", voters), func(b *testing.B) {
			ctx := b.Context()
			pool := dbtest.SetupSchemaPool(b, ctx, dbtest.DatabaseURL(b, "qualification_bench"), "qualification_bench")
			derivationbootstrap.MustMigrate(b, ctx, pool, "test-v1")
			s := trust.New(pool)
			if _, err := pool.Exec(ctx, `
				INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops)
				SELECT lpad(i::text,64,'a'), CASE WHEN i=1 THEN 0 ELSE 1 END, i=1,
				    CASE WHEN i=1 THEN 0 ELSE 1 END
				FROM generate_series(1,$1::integer) i
			`, voters); err != nil {
				b.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `
				INSERT INTO trust_seeds(pubkey)
				SELECT pubkey FROM trust_graph_snapshot WHERE is_seed;
				INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
				SELECT pubkey,pubkey,100,3,'sig','','{}'::jsonb FROM trust_graph_snapshot;
				INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
				SELECT lpad(j::text,64,'b'),g.pubkey,g.pubkey,100,1
				FROM trust_graph_snapshot g
				CROSS JOIN LATERAL generate_series(1,CASE
				    WHEN right(g.pubkey,1)='1' THEN 500
				    WHEN right(g.pubkey,1) IN ('2','3') THEN 100
				    ELSE 20
				END) j;
				ANALYZE follower_edges; ANALYZE trust_graph_snapshot
			`); err != nil {
				b.Fatal(err)
			}
			var edges int64
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM follower_edges`).Scan(&edges); err != nil {
				b.Fatal(err)
			}

			var electorate, aggregation, repair time.Duration
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				if _, err := pool.Exec(ctx, `UPDATE trust_graph_snapshot SET refreshed_at=now()`); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				progress, err := s.AdvanceQualifiedAudience(ctx)
				if err != nil || progress.Phase != "ready" || progress.Generation != int64(i+1) {
					b.Fatalf("publication = %#v/%v", progress, err)
				}
				electorate += progress.Electorate
				aggregation += progress.Aggregation
				repair += progress.Repair
			}
			b.StopTimer()
			var count, candidateBytes int64
			if err := pool.QueryRow(ctx, `
				SELECT follower_count, pg_total_relation_size('qualified_audience_counts') +
				    pg_total_relation_size('qualified_audience_voters') +
				    pg_total_relation_size('qualified_audience_dirty_targets')
				FROM read_qualified_follower_count(lpad('1',64,'b'),true)
			`).Scan(&count, &candidateBytes); err != nil || count != int64(voters) {
				b.Fatalf("hub count = %d/%v", count, err)
			}
			b.ReportMetric(float64(electorate.Nanoseconds())/float64(b.N), "ns/pin")
			b.ReportMetric(float64(aggregation.Nanoseconds())/float64(b.N), "ns/aggregate")
			b.ReportMetric(float64(repair.Nanoseconds())/float64(b.N), "ns/repair")
			b.ReportMetric(float64(edges), "edges/fixture")
			b.ReportMetric(float64(candidateBytes), "publisher-B")
		})
	}
}

// BenchmarkPublicAudienceBreadth exercises more distinct targets than fit in
// the aggregate hash table. Use disposable PostgreSQL with the runtime role's
// 64 MiB temp_file_limit and -benchtime=1x. Setup writes 2.27 million edges.
func BenchmarkPublicAudienceBreadth(b *testing.B) {
	ctx := b.Context()
	pool := dbtest.SetupSchemaPool(b, ctx, dbtest.DatabaseURL(b, "audience_breadth"), "audience_breadth")
	derivationbootstrap.MustMigrate(b, ctx, pool, "test-v1")
	s := trust.New(pool)
	var capKB int64
	if err := pool.QueryRow(ctx, "SELECT setting::bigint FROM pg_settings WHERE name='temp_file_limit' AND unit='kB'").Scan(&capKB); err != nil {
		b.Fatal(err)
	}
	if capKB < 0 || capKB > 65536 {
		b.Skip("requires disposable PostgreSQL with temp_file_limit at most 64 MiB")
	}
	exec := func(q string, args ...any) {
		b.Helper()
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			b.Fatal(err)
		}
	}
	exec(`INSERT INTO trust_seeds(pubkey) SELECT lpad(to_hex(i),64,'0') FROM generate_series(1,20)i;
 INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops)
 SELECT lpad(to_hex(i),64,'0'),CASE WHEN i<=20 THEN 0 ELSE 2 END,i<=20,CASE WHEN i<=20 THEN 0 ELSE 2 END FROM generate_series(1,78000)i;
 INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
 SELECT pubkey,pubkey,10,3,'sig','','{}'::jsonb FROM trust_graph_snapshot`)
	// Five distinct voters per target. Vary their keys across the full
	// electorate and bound each transition table to 10,000 rows.
	for start := 0; start < 454000; start += 2000 {
		exec(`INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
  SELECT lpad(to_hex(100000+i),64,'0'),voter,voter,10,1 FROM (
    SELECT i,lpad(to_hex(1+(i*5+j)%78000),64,'0') AS voter
    FROM generate_series($1::int,$1::int+1999)i CROSS JOIN generate_series(0,4)j
  ) cohort`, start)
	}
	exec("ANALYZE follower_edges; ANALYZE trust_graph_snapshot")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		exec("UPDATE trust_graph_snapshot SET refreshed_at=now()")
		b.StartTimer()
		p, err := s.AdvancePublicQualification(ctx, "")
		b.StopTimer()
		if err != nil || p.Phase != "ready" || p.Generation != int64(i+1) || p.Targets != 454000 || p.Voters != 78000 {
			b.Fatalf("publication = %+v/%v", p, err)
		}
		var valid bool
		if err := pool.QueryRow(ctx, "SELECT count(*)=454000 AND bool_and(follower_count=5) FROM qualified_audience_counts").Scan(&valid); err != nil || !valid {
			b.Fatalf("membership mismatch %v", err)
		}
	}
}
