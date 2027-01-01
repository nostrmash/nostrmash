package derivation_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestZapAuthorAnalyticsFollowProjectedSender(t *testing.T) {
	payer, signer, receiver := strings.Repeat("ab", 32), strings.Repeat("cd", 32), strings.Repeat("ef", 32)
	for _, tc := range []struct {
		name   string
		tags   [][]string
		sender string
	}{
		{"description", [][]string{{"description", `{"pubkey":"` + strings.ToUpper(payer) + `","kind":9734}`}, {"P", signer}}, payer},
		{"tag", [][]string{{"description", "invalid"}, {"P", payer}}, payer},
		{"service_fallback", nil, signer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
			derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
			h := derivation.NewHandlers(pool)
			pg := store.NewPostgresStore(pool)
			now := time.Now().UTC().Add(-time.Minute)
			tags := append([][]string{{"p", receiver}, {"amount", "21000"}}, tc.tags...)
			event := newEventForTest(strings.Repeat("34", 32), signer, now.Unix(), 9735, tags, "", now)
			if err := pg.InsertCanonicalEvent(ctx, event, extractTagsFromRaw(t, event.RawJSON), "wss://relay.one", event.FirstSeenAt); err != nil {
				t.Fatal(err)
			}
			if err := h.DeriveEventBundle(ctx, event.ID); err != nil {
				t.Fatal(err)
			}
			// A repeated mark must coalesce with the original participants.
			if err := h.MarkAuthorAnalyticsDirty(ctx, event.ID); err != nil {
				t.Fatal(err)
			}
			var sender string
			var daily int64
			var queued bool
			if err := pool.QueryRow(ctx, `
				SELECT z.sender_pubkey, COALESCE(a.engagement_given, 0),
				       EXISTS (SELECT FROM pending_author_analytics_recomputes WHERE pubkey = z.sender_pubkey)
				FROM zap_receipts z
				LEFT JOIN author_activity_daily a
				  ON a.pubkey = z.sender_pubkey AND a.activity_date = to_timestamp(z.created_at)::date
				WHERE z.zap_receipt_id = $1
			`, event.ID).Scan(&sender, &daily, &queued); err != nil {
				t.Fatal(err)
			}
			if sender != tc.sender || daily != 1 {
				t.Fatalf("projected sender matches=%v, daily=%d", sender == tc.sender, daily)
			}
			drained, err := h.DrainPendingAuthorAnalyticsBatch(ctx, 10)
			if err != nil {
				t.Fatal(err)
			}
			var n, correct int
			if err := pool.QueryRow(ctx, `
				SELECT count(*), count(*) FILTER (WHERE engagement_given = 1)
				FROM author_engagement_stats
				WHERE pubkey = $1
			`, sender).Scan(&n, &correct); err != nil {
				t.Fatal(err)
			}
			if !queued || n == 0 || correct != n {
				t.Fatalf("sender queued=%t, daily=%d, correct windows=%d of %d", queued, daily, correct, n)
			}
			want := 3
			if sender == signer {
				want = 2
			}
			if drained != want {
				t.Fatalf("drained %d authors, want %d", drained, want)
			}
		})
	}
}

func TestZapNoReceiverLeavesSenderOutOfQueue(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	h := derivation.NewHandlers(pool)
	pg := store.NewPostgresStore(pool)
	now := time.Now().UTC().Add(-time.Minute)
	payer := strings.Repeat("ab", 32)
	event := newEventForTest(strings.Repeat("34", 32), strings.Repeat("cd", 32), now.Unix(), 9735,
		[][]string{{"P", payer}, {"amount", "21000"}}, "", now)
	if err := pg.InsertCanonicalEvent(ctx, event, extractTagsFromRaw(t, event.RawJSON), "wss://relay.one", now); err != nil {
		t.Fatal(err)
	}
	if err := h.DeriveEventBundle(ctx, event.ID); err != nil {
		t.Fatal(err)
	}
	var queued bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT FROM pending_author_analytics_recomputes WHERE pubkey = $1)
	`, payer).Scan(&queued); err != nil {
		t.Fatal(err)
	}
	if queued {
		t.Fatal("sent engagement cannot change without a receiver")
	}
}
