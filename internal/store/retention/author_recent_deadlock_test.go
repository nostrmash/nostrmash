package retention

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store/retention/retentiondb"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func authorDeleteTestPool(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "author recent retention"), "author_recent_delete")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestAuthorRecentDeleteFKCycleAndExclusion(t *testing.T) {
	pool := authorDeleteTestPool(t, context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	now := time.Now().UTC()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json, first_seen_at)
		SELECT id, 'author', stamp, 0, 'signature', '', '{}'::jsonb, now() - interval '100 days'
		FROM (VALUES ('a', 100), ('b', 200), ('winner', 300)) v(id, stamp);
		INSERT INTO author_recent_events (author_pubkey, event_id, created_at, derivation_version)
		SELECT pubkey, id, created_at, 1 FROM events;
		INSERT INTO replaceable_state (pubkey, kind, d_tag, event_id, created_at, derivation_version)
		VALUES ('author', 0, '', 'winner', 300, 1);
		INSERT INTO replaceable_event_purge (event_id, created_at)
		VALUES ('a', 100), ('b', 200);
	`)
	begin := func() pgx.Tx {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		return tx
	}

	// Pause each unguarded transaction after the first victim, at the same
	// lock-acquisition points as the production multi-row deletes. The
	// parent delete uses the real FK trigger to lock b's child row.
	child, parent := begin(), begin()
	if _, err := child.Exec(ctx, `DELETE FROM author_recent_events WHERE event_id='a'`); err != nil {
		t.Fatal(err)
	}
	if _, err := parent.Exec(ctx, `DELETE FROM events WHERE id='b'`); err != nil {
		t.Fatal(err)
	}
	var childPID, parentPID int32
	if err := child.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&childPID); err != nil {
		t.Fatal(err)
	}
	if err := parent.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&parentPID); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 2)
	go func() {
		_, err := retentiondb.New(child).PruneAuthorRecentEventsByCap(ctx, retentiondb.PruneAuthorRecentEventsByCapParams{
			TouchedSince: tsz(now.Add(-time.Hour)), AuthorScanLimit: 5000,
			PerAuthorCap: 1, AuthorBatchLimit: 500, DeleteBatchLimit: 5000,
		})
		_ = child.Rollback(context.Background())
		done <- err
	}()
	for {
		var blocked bool
		if err := pool.QueryRow(ctx, "SELECT $2 = ANY(pg_blocking_pids($1))", childPID, parentPID).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	go func() {
		_, err := retentiondb.New(parent).PurgeSupersededReplaceableEvents(ctx, retentiondb.PurgeSupersededReplaceableEventsParams{
			Kinds: []int32{0}, SupersededBefore: tsz(now), DeadGraceBefore: tsz(now), RowLimit: 20,
		})
		_ = parent.Rollback(context.Background())
		done <- err
	}()
	var deadlocks int
	for range 2 {
		err := <-done
		if err == nil {
			continue
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "40P01" || !strings.Contains(pgErr.Detail, "ShareLock on transaction") {
			t.Fatalf("unexpected result: %v", err)
		}
		t.Logf("%s (%s): %s; %s", pgErr.Message, pgErr.Code, pgErr.Detail, pgErr.Where)
		deadlocks++
	}
	if deadlocks != 1 {
		t.Fatalf("reproduced %d deadlocks, want one", deadlocks)
	}

	s := New(pool)
	holder := begin()
	if _, err := holder.Exec(ctx, authorRecentDeleteLockSQL); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.PruneAuthorRecentEventsByCap(ctx, now.Add(-time.Hour), "", 1, 500, 5000); !errors.Is(err, lifecycle.ErrRetentionDeleteBusy) {
		t.Fatalf("cap contention = %v", err)
	}
	if _, _, err := s.PruneAuthorRecentEventsByAge(ctx, now, 5000); !errors.Is(err, lifecycle.ErrRetentionDeleteBusy) {
		t.Fatalf("age contention = %v", err)
	}
	if _, err := s.PurgeSupersededReplaceableEvents(ctx, now, now, 20); !errors.Is(err, lifecycle.ErrRetentionDeleteBusy) {
		t.Fatalf("parent contention = %v", err)
	}
	stale := lifecycle.WithServingGeneration(ctx, lifecycle.Effective{Generation: 1, Digest: "stale"})
	if _, _, _, err := s.PruneAuthorRecentEventsByCap(stale, now.Add(-time.Hour), "", 1, 500, 5000); err == nil ||
		!strings.Contains(err.Error(), "stale generation") {
		t.Fatalf("delete exclusion was consulted before fresh lifecycle authority: %v", err)
	}
	// The same exclusion does not gate ordinary event inserts.
	exec(`INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json) VALUES ('independent','writer',500,1,'sig','','{}')`)
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if deleted, _, _, err := s.PruneAuthorRecentEventsByCap(ctx, now.Add(-time.Hour), "", 1, 500, 5000); err != nil || deleted != 2 {
		t.Fatalf("cap deleted %d: %v", deleted, err)
	}
	if deleted, err := New(pool).PurgeSupersededReplaceableEvents(ctx, now, now, 20); err != nil || deleted != 2 {
		t.Fatalf("restart parent deleted %d: %v", deleted, err)
	}
	var events []string
	if err := pool.QueryRow(ctx, `SELECT array_agg(id ORDER BY id) FROM events`).Scan(&events); err != nil || strings.Join(events, ",") != "independent,winner" {
		t.Fatalf("surviving canonical events = %v: %v", events, err)
	}
}

func TestAuthorRecentCapTraversesColdAndTouchedAuthors(t *testing.T) {
	ctx := context.Background()
	pool := authorDeleteTestPool(t, ctx)
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := pool.Exec(ctx, `
		WITH fixture AS (
			SELECT 'middle-' || lpad(i::text,5,'0') AS pubkey, 'single-' || i AS id,
			       $1::bigint AS stamp, now() AS projected
			FROM generate_series(1, 5100) i
			UNION ALL
			SELECT 'z-overflow', lpad(i::text,5,'0'), $1,
			       CASE WHEN i = 1 THEN now() - interval '1 day' ELSE now() - interval '9 days' END
			FROM generate_series(1, 205) i
			UNION ALL
			SELECT 'cold', 'cold-' || i, CASE WHEN i = 1 THEN $1 - 1000 ELSE $1 END,
			       now() - interval '9 days'
			FROM generate_series(1, 202) i
		), seeded AS (
			INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
			SELECT id,pubkey,stamp,1,'sig','','{}' FROM fixture
		)
		INSERT INTO author_recent_events (author_pubkey,event_id,created_at,derivation_version,projected_at)
		SELECT pubkey,id,stamp,1,projected FROM fixture
	`, now.Unix()); err != nil {
		t.Fatal(err)
	}
	s := New(pool)
	if n, _, err := s.PruneAuthorRecentEventsByAge(ctx, now.Add(-time.Minute), 2); n != 1 || err != nil {
		t.Fatalf("age deleted %d: %v", n, err)
	}
	// The former most-recent-5000 selection never reaches this offender.
	var wouldFind bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT FROM (
				SELECT author_pubkey FROM author_recent_events
				WHERE projected_at >= now() - interval '7 days'
				GROUP BY author_pubkey ORDER BY max(projected_at) DESC LIMIT 5000
			) previous_page WHERE author_pubkey = 'z-overflow'
		)
	`).Scan(&wouldFind); err != nil || wouldFind {
		t.Fatalf("legacy traversal found offender=%v: %v", wouldFind, err)
	}
	var cursor string
	var total int64
	for page := 0; ; page++ {
		if page > 10 {
			t.Fatal("cap cursor did not terminate")
		}
		n, next, more, err := s.PruneAuthorRecentEventsByCap(ctx, now.Add(-lifecycle.AuthorRecentCapTouchWindow), cursor, 200, 1, 2)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("page %d: cursor %q to %q, deleted %d, more %v", page, cursor, next, n, more)
		if page == 0 && (n != 0 || !more || next == "") {
			t.Fatalf("empty first page failed to advance: %d %q %v", n, next, more)
		}
		total += n
		if !more {
			break
		}
		cursor = next
		// A process restart can restart at the beginning, even after a
		// committed partial delete of an author's excess.
		if page == 1 {
			s, cursor = New(pool), ""
		}
	}
	var cold, count int
	var oldest string
	if err := pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM author_recent_events WHERE author_pubkey='cold'),
		       count(*), min(event_id) FROM author_recent_events WHERE author_pubkey='z-overflow'
	`).Scan(&cold, &count, &oldest); err != nil || total != 5 || cold != 201 || count != 200 || oldest != "00006" {
		t.Fatalf("cap deleted=%d cold=%d survivors=%d lowest tie=%s error=%v", total, cold, count, oldest, err)
	}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, _, err := s.PruneAuthorRecentEventsByCap(stopped, now.Add(-time.Hour), "", 1, 1, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("stopped context: %v", err)
	}
}

func TestAuthorRecentDeleteRetryBoundaries(t *testing.T) {
	ctx := context.Background()
	pool := authorDeleteTestPool(t, ctx)
	s := New(pool)
	for _, tc := range []struct {
		name      string
		code      string
		failures  int
		wantTries int64
		wantError bool
	}{
		{"transient", "40P01", 2, 3, false},
		{"exhausted", "40P01", 4, 3, true},
		{"permanent", "23514", 1, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := pool.Exec(ctx, "CREATE SEQUENCE retry_attempts"); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if _, err := pool.Exec(ctx, "DROP SEQUENCE retry_attempts"); err != nil {
					t.Error(err)
				}
			}()
			// A sequence records attempts independently of failed transactions.
			_, err := pool.Exec(ctx, `
				CREATE OR REPLACE FUNCTION retention_retry_fault(max_failures int, code text) RETURNS void
				LANGUAGE plpgsql AS $$
				BEGIN
					IF nextval('retry_attempts') <= max_failures THEN
						RAISE EXCEPTION USING ERRCODE=code, MESSAGE='injected test error';
					END IF;
				END;
				$$;
			`)
			if err != nil {
				t.Fatal(err)
			}
			txnIDs := map[string]bool{}
			err = s.guardedAuthorRecentDelete(ctx, func(ctx context.Context, tx pgx.Tx, _ *retentiondb.Queries) error {
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > retentionStatementTimeout {
					t.Fatal("missing whole-batch retry budget")
				}
				var id string
				if err := tx.QueryRow(ctx, "SELECT pg_current_xact_id()::text").Scan(&id); err != nil {
					return err
				}
				if txnIDs[id] {
					t.Fatalf("reused transaction %s", id)
				}
				txnIDs[id] = true
				_, err := tx.Exec(ctx, "SELECT retention_retry_fault($1,$2)", tc.failures, tc.code)
				return err
			})
			if (err != nil) != tc.wantError || errors.Is(err, lifecycle.ErrRetentionDeadlockRetries) != (tc.name == "exhausted") {
				t.Fatalf("retry result = %v", err)
			}
			var tries int64
			if err := pool.QueryRow(ctx, "SELECT last_value FROM retry_attempts").Scan(&tries); err != nil || tries != tc.wantTries {
				t.Fatalf("tries=%d want %d: %v", tries, tc.wantTries, err)
			}
		})
	}
}
