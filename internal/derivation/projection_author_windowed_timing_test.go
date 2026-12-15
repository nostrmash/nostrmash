package derivation

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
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
	const preserved = "SELECT ctid::text || '/' || updated_at::text FROM author_activity_windows WHERE pubkey='alice' AND window_days=7 AND hour_of_day=14"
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

func TestAuthorActivityWindowsActiveFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "active author fallback"), "active_window")
	if err := dbmigrate.Migrate(ctx, pool, "test-v2"); err != nil {
		t.Fatal(err)
	}
	h := NewHandlers(pool)
	cutoff := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Unix()
	// 20,000 distinct reactions across every hour of the calendar. No hourly rollup.
	_, err := pool.Exec(ctx, `
        WITH source AS (
            INSERT INTO events (id,pubkey,kind,created_at,sig,content,raw_json,first_seen_at)
            SELECT 'react-'||n,'reactor',7,$1::bigint+(n%168)*3600,'fixture','+','{}'::jsonb,now()
            FROM generate_series(1,20000) n
            RETURNING id,created_at
        )
        INSERT INTO reaction_events(event_id,target_event_id,reactor_pubkey,content,created_at,derivation_version,target_pubkey)
        SELECT id,'target','reactor','+',created_at,1,'active' FROM source
    `, cutoff)
	if err != nil {
		t.Fatal(err)
	}
	refresh := func() error {
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if err := lockPubkeyForWriteTx(ctx, tx, "active", pubkeyLockNamespaceAuthorAnalytics); err != nil {
				return err
			}
			return h.upsertAuthorActivityWindowsTx(ctx, tx, "active", 7, cutoff, 5)
		})
	}
	if err := refresh(); err != nil {
		t.Fatal(err)
	}
	const lsn = "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint"
	var before, after int64
	if err := pool.QueryRow(ctx, lsn).Scan(&before); err != nil {
		t.Fatal(err)
	}
	durations := make([]time.Duration, 50)
	failures := make(chan error, 2)
	var workers sync.WaitGroup
	for lane := 0; lane < 2; lane++ {
		workers.Go(func() {
			for j := lane; j < len(durations); j += 2 {
				start := time.Now()
				if err := refresh(); err != nil {
					failures <- err
					return
				}
				durations[j] = time.Since(start)
			}
		})
	}
	workers.Wait()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, lsn).Scan(&after); err != nil {
		t.Fatal(err)
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	t.Logf("50 contended 20k-reaction fallback refreshes, WAL %d bytes, p50 %s, p95 %s",
		after-before, durations[24], durations[47])
	var buckets, reactions, engagement, revision int
	if err := pool.QueryRow(ctx, `
        SELECT count(*),sum(reaction_received),sum(engagement_received),min(derivation_version)
        FROM author_activity_windows WHERE pubkey='active' AND window_days=7
    `).Scan(&buckets, &reactions, &engagement, &revision); err != nil {
		t.Fatal(err)
	}
	if buckets != 168 || reactions != 20000 || engagement != 20000 || revision != 5 {
		t.Fatalf("buckets=%d reactions=%d engagement=%d revision=%d", buckets, reactions, engagement, revision)
	}
}
