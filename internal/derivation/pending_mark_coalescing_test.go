package derivation_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestDirtyMarkCoalescesOnlyBeforeClaim(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "pending-coalescing")
	at := time.Now().UTC()
	const author = "pending-coalesced-author"
	event := newEventForTest("pending-coalesced-note", author, at.Unix(), 1, nil, "note", at)
	pg := store.NewPostgresStore(pool)
	if err := pg.InsertCanonicalEvent(ctx, event, nil, "wss://fixture.invalid", event.FirstSeenAt); err != nil {
		t.Fatal(err)
	}
	h := derivation.NewHandlers(pool)
	for _, tc := range []struct {
		name       string
		mark       func(context.Context, string) error
		read       string
		setClaimed string
	}{
		{
			"profile", h.MarkProfileStatsDirty,
			"SELECT marked_at,xmin::text FROM pending_profile_stats_recomputes WHERE pubkey=$1",
			"UPDATE pending_profile_stats_recomputes SET claimed_at=now(), claim_token=gen_random_uuid(), marked_at=now()+interval '1 second' WHERE pubkey=$1",
		},
		{
			"author", h.MarkAuthorAnalyticsDirty,
			"SELECT marked_at,xmin::text FROM pending_author_analytics_recomputes WHERE pubkey=$1",
			"UPDATE pending_author_analytics_recomputes SET claimed_at=now(), claim_token=gen_random_uuid(), marked_at=now()+interval '1 second' WHERE pubkey=$1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.mark(ctx, event.ID); err != nil {
				t.Fatal(err)
			}
			read := func() (time.Time, string) {
				t.Helper()
				var marked time.Time
				var xmin string
				if err := pool.QueryRow(ctx, tc.read, author).Scan(&marked, &xmin); err != nil {
					t.Fatal(err)
				}
				return marked, xmin
			}
			first, originalTuple := read()
			for range 4 {
				if err := tc.mark(ctx, event.ID); err != nil {
					t.Fatal(err)
				}
			}
			if marked, tuple := read(); !marked.Equal(first) || tuple != originalTuple {
				t.Fatalf("unclaimed queue row was rewritten: %s vs %s (%s vs %s)", marked, first, tuple, originalTuple)
			}
			if _, err := pool.Exec(ctx, tc.setClaimed, author); err != nil {
				t.Fatal(err)
			}
			captured, claimedTuple := read()
			if err := tc.mark(ctx, event.ID); err != nil {
				t.Fatal(err)
			}
			if marked, tuple := read(); !marked.After(captured) || tuple == claimedTuple {
				t.Fatalf("claimed row did not get a fresh generation: %s vs %s (%s vs %s)", marked, captured, tuple, claimedTuple)
			}
		})
	}
}

func TestPendingMarkWALProbe(t *testing.T) {
	if os.Getenv("RUN_COALESCING_PROBE") != "1" {
		t.Skip("run on the disposable hosted database before other database tests")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "pending-mark-wal")
	const seed = `
		INSERT INTO pending_profile_stats_recomputes(pubkey,claim_token,claimed_at)
		SELECT 'fixture-'||i,CASE WHEN i%20=0 THEN gen_random_uuid() END,CASE WHEN i%20=0 THEN now() END
		FROM generate_series(1,80) AS f(i)
	`
	const control = `
		INSERT INTO pending_profile_stats_recomputes(pubkey)
		SELECT pubkey FROM unnest($1::text[]) AS pubkey ORDER BY pubkey COLLATE "C"
		ON CONFLICT (pubkey) DO UPDATE SET marked_at=now()
	`
	candidate := strings.Replace(control, "SET marked_at=now()", `
		SET marked_at=GREATEST(clock_timestamp(),pending_profile_stats_recomputes.marked_at+interval '1 microsecond')
		WHERE pending_profile_stats_recomputes.claim_token IS NOT NULL`, 1)
	for _, variant := range []struct{ name, query string }{{"original", control}, {"coalesced", candidate}} {
		if _, err := pool.Exec(ctx, "TRUNCATE pending_profile_stats_recomputes"); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, seed); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "CHECKPOINT"); err != nil {
			t.Fatal(err)
		}
		var baseline string
		if err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&baseline); err != nil {
			t.Fatal(err)
		}
		var keys []string
		rows, err := pool.Query(ctx, "SELECT pubkey FROM pending_profile_stats_recomputes ORDER BY pubkey")
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var key string
			if err := rows.Scan(&key); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			keys = append(keys, key)
		}
		rows.Close()
		if err := rows.Err(); err != nil || len(keys) != 80 {
			t.Fatalf("keys=%d err=%v", len(keys), err)
		}
		at := time.Now()
		var rowsUpdated int64
		batch := make([]string, 16)
		for i := range 200 {
			for j := range batch {
				batch[j] = keys[((i*len(batch)+j)*17)%len(keys)]
			}
			tag, err := pool.Exec(ctx, variant.query, batch)
			if err != nil {
				t.Fatal(err)
			}
			rowsUpdated += tag.RowsAffected()
		}
		elapsed := time.Since(at)
		var wal int64
		if err := pool.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint", baseline).Scan(&wal); err != nil {
			t.Fatal(err)
		}
		want := int64(3200)
		if variant.name == "coalesced" {
			want = 160
		}
		if rowsUpdated != want {
			t.Fatalf("%s wrote %d rows, wanted %d", variant.name, rowsUpdated, want)
		}
		t.Logf("%s updated=%d wal_bytes=%d elapsed=%v", variant.name, rowsUpdated, wal, elapsed)
	}
}
