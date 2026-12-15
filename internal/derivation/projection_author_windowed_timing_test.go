package derivation

import (
	"context"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestAuthorActivityWindowsSparseRefresh(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "author timing"), "author_timing")
	if err := dbmigrate.Migrate(ctx, pool, "test-v2"); err != nil {
		t.Fatal(err)
	}
	h := NewHandlers(pool)
	h.incrementalWindowedRollups = true
	cutoff := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Unix()

	exec := func(statement string) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	refresh := func(days, version int, commit bool) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if err = h.upsertAuthorActivityWindowsTx(ctx, tx, "alice", days, cutoff, version); err != nil {
			t.Fatal(err)
		}
		if commit {
			if err = tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	read := func(statement string) string {
		t.Helper()
		var value string
		if err := pool.QueryRow(ctx, statement).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	exec(`INSERT INTO author_hourly_activity
	    (pubkey,activity_date,day_of_week,hour_of_day,engagement_received,reaction_received)
	    VALUES ('alice','2026-12-01',2,14,1,1),('alice','2026-12-01',2,16,2,2)`)
	for _, days := range []int{7, 30, 90} {
		refresh(days, 1, true)
	}
	const preserved = "SELECT ctid::text FROM author_activity_windows WHERE pubkey='alice' AND window_days=7 AND hour_of_day=14"
	tuple := read(preserved)
	const walPosition = "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint"
	var before, after int64
	if err := pool.QueryRow(ctx, walPosition).Scan(&before); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		refresh(7, 1, true)
	}
	if err := pool.QueryRow(ctx, walPosition).Scan(&after); err != nil {
		t.Fatal(err)
	}
	t.Logf("50 unchanged independent refreshes, cluster WAL %d bytes", after-before)
	if read(preserved) != tuple {
		t.Error("unchanged bucket was rewritten")
	}

	exec(`DELETE FROM author_hourly_activity WHERE pubkey='alice' AND hour_of_day=16`)
	refresh(7, 1, false)
	if read(`SELECT count(*)::text FROM author_activity_windows WHERE window_days=7`) != "2" {
		t.Fatal("rolled-back refresh changed committed buckets")
	}
	refresh(7, 1, true)
	if read(`SELECT count(*)::text FROM author_activity_windows WHERE window_days=7`) != "1" || read(preserved) != tuple {
		t.Error("vanished bucket should be removed without rewriting the retained bucket")
	}
	if read(`SELECT count(*)::text FROM author_activity_windows WHERE window_days IN (30,90)`) != "4" {
		t.Fatal("refresh affected other windows")
	}
	exec(`UPDATE author_hourly_activity SET engagement_received=3,reaction_received=3`)
	refresh(7, 2, true)
	if read(`SELECT (engagement_received=3 AND reaction_received=3 AND derivation_version=2)::text
	    FROM author_activity_windows WHERE window_days=7`) != "true" {
		t.Fatal("changed bucket or derivation version was lost")
	}
	exec(`DELETE FROM author_hourly_activity WHERE pubkey='alice'`)
	refresh(7, 2, true)
	if read(`SELECT count(*)::text FROM author_activity_windows WHERE window_days=7`) != "0" {
		t.Fatal("empty fallback failed to remove the previous bucket")
	}
}
