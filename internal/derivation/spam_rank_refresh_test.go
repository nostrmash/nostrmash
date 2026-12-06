package derivation_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestSpamAccountRankingReversal(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	handlers := derivation.NewHandlers(pool)
	s := store.NewPostgresStore(pool)
	actor := strings.Repeat("a", 64)
	now := time.Now().UTC().Add(-time.Hour)
	for _, event := range []model.Event{
		newEventForTest("actor-profile", actor, now.Unix(), 0, nil, `{"name":"example"}`, now),
		newEventForTest("actor-note", actor, now.Unix(), 1, nil, "own note", now),
		newEventForTest("paid-profile", "recipient", now.Unix(), 0, nil, `{"name":"recipient"}`, now),
		newEventForTest("paid", "recipient", now.Unix(), 1, nil, "fundraiser", now),
		newEventForTest("paid-human", "wallet", now.Unix(), 9735, [][]string{{"e", "paid"}, {"p", "recipient"}, {"amount", "3000"}}, "", now),
		newEventForTest("paid-spam", "wallet", now.Unix(), 9735, [][]string{{"e", "paid"}, {"p", "recipient"}, {"P", actor}, {"amount", "7000"}}, "", now),
		newEventForTest("root", "author", now.Unix(), 1, nil, "an example", now),
		newEventForTest("vote", actor, now.Unix(), 7, [][]string{{"e", "root"}}, "+", now),
	} {
		if err := s.InsertCanonicalEvent(ctx, event, extractTagsFromRaw(t, event.RawJSON), "wss://example.test", now); err != nil {
			t.Fatal(err)
		}
		if err := handlers.DeriveEventBundle(ctx, event.ID); err != nil {
			t.Fatal(err)
		}
	}
	if row := readNoteDiscoveryStatsRow(t, ctx, pool, "root"); row.Score24h <= 0 {
		t.Fatal(row)
	}
	for _, flagged := range []bool{true, false} {
		sql := "INSERT INTO spam_accounts VALUES ($1)"
		if !flagged {
			sql = "DELETE FROM spam_accounts WHERE pubkey=$1"
		}
		if _, err := pool.Exec(ctx, sql, actor); err != nil {
			t.Fatal(err)
		}
		if err := handlers.ExpandSpamRankChange(ctx); err != nil {
			t.Fatal(err)
		}
		for {
			more, err := handlers.RefreshNextSpamRank(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !more {
				break
			}
		}
		rows, err := s.GetTrendingNotes(ctx, 24*time.Hour, "", 100, 0)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, row := range rows {
			if row.EventID == "actor-note" {
				found = true
			}
		}
		if found == flagged {
			t.Fatalf("own note visibility=%v while flagged=%v", found, flagged)
		}
		expectedSats := float64(10)
		if flagged {
			expectedSats = 3
		}
		boundary := int64(10)
		for _, cursor := range []*int64{nil, &boundary} {
			paid, err := s.GetPrimalTrendingNotes(ctx, "score_24h", now.Unix()-10, 10, 0, cursor, true)
			if err != nil || len(paid) != 1 || paid[0].EventID != "paid" || paid[0].Score != expectedSats || paid[0].ZapMSats != 10000 {
				t.Fatalf("flagged=%v paid ranking: %+v, %v", flagged, paid, err)
			}
		}
		row := readNoteDiscoveryStatsRow(t, ctx, pool, "root")
		if (row.Score24h == 0) != flagged || row.ReactionCount != 1 {
			t.Fatalf("flagged=%v, row=%+v", flagged, row)
		}
	}
}
