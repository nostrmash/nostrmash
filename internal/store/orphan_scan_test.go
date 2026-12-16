package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestLedgerCursorRollsBackAndResumesAcrossWorkers(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test")
	cutoff := time.Now().UTC()
	for _, projection := range []string{"e", "b", "d", "c", "a"} {
		insertAppliedStatDeltaRow(t, ctx, pool, "one_key", projection, cutoff.Add(-time.Hour))
	}
	page := func() (int64, bool, error) {
		return NewPostgresStore(pool).PruneOrphanedAppliedStatDeltas(ctx, cutoff, 2)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE retention_scan_cursor ADD CONSTRAINT test_cursor_write_guard CHECK(target <> 'applied_stat_deltas' OR last_id = '')`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := page(); err == nil {
		t.Fatal("cursor update should fail")
	}
	if rows := remainingAppliedStatDeltas(t, ctx, pool); len(rows) != 5 {
		t.Fatalf("delete escaped failed transaction %v", rows)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE retention_scan_cursor DROP CONSTRAINT test_cursor_write_guard`); err != nil {
		t.Fatal(err)
	}
	type result struct {
		n    int64
		more bool
		err  error
	}
	pages := make(chan result, 2)
	for range 2 {
		go func() { n, more, err := page(); pages <- result{n, more, err} }()
	}
	for range 2 {
		r := <-pages
		if r.err != nil || !r.more || r.n != 2 {
			t.Fatalf("page %+v", r)
		}
	}
	if got := remainingAppliedStatDeltas(t, ctx, pool); len(got) != 1 || got[0] != "one_key|e" {
		t.Fatalf("cursor did not resume in projection-name order: %v", got)
	}
	// Insert behind the cursor. This belongs to the next pass.
	insertAppliedStatDeltaRow(t, ctx, pool, "before", "a", cutoff.Add(-time.Hour))
	for range 2 {
		n, more, err := page()
		if err != nil || more || n != 1 {
			t.Fatalf("wrapped page deleted=%d more=%v err=%v", n, more, err)
		}
	}
	if rows := remainingAppliedStatDeltas(t, ctx, pool); len(rows) != 0 {
		t.Fatalf("skipped keys %v", rows)
	}
}

func BenchmarkSparseOrphanPage(b *testing.B) {
	ctx := context.Background()
	url := dbtest.DatabaseURL(b, "sparse orphan scan")
	for _, size := range []int{2000, 20000} {
		b.Run(fmt.Sprintf("rows_%d", size), func(b *testing.B) {
			pool := dbtest.SetupSchemaPool(b, ctx, url, "sparse_bench")
			if err := dbmigrate.Migrate(ctx, pool, "bench"); err != nil {
				b.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
 SELECT lpad(i::text,10,'0'),'author',1,1,'sig','','{}' FROM generate_series(1,$1::integer) i`, size); err != nil {
				b.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `INSERT INTO applied_stat_delta_keys(event_id,projection_code,applied_at)
 SELECT id,(SELECT code FROM stat_delta_projection_codes WHERE name='profile_public_stats'),now()-interval '2 days' FROM events`); err != nil {
				b.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `ANALYZE events; ANALYZE search_documents; ANALYZE applied_stat_delta_keys`); err != nil {
				b.Fatal(err)
			}
			s := NewPostgresStore(pool)
			for _, table := range []string{"documents", "ledger"} {
				b.Run(table, func(b *testing.B) {
					cutoff := time.Now()
					for b.Loop() {
						var n int64
						var err error
						if table == "documents" {
							n, _, err = s.PruneOrphanedSearchDocuments(ctx, 128)
						} else {
							n, _, err = s.PruneOrphanedAppliedStatDeltas(ctx, cutoff, 128)
						}
						if err != nil || n != 0 {
							b.Fatalf("deleted=%d err=%v", n, err)
						}
					}
				})
			}
		})
	}
}
