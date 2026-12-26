package derivation_test

import (
	"context"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestReplyActivityUsesProjectedRecipient(t *testing.T) {
	for _, mode := range []string{"parent_first", "late_parent", "late_and_rederive", "duplicate_race", "parent_removed", "removed_reproject", "failed_reproject", "dirty_failure", "unclaimed", "self"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
			derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
			h := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{
				IncrementalProfilePublicStats: boolPtr(true), IncrementalAuthorActivityDaily: boolPtr(true),
				IncrementalWindowedRollups: boolPtr(true)})
			s := store.NewPostgresStore(pool)
			at := time.Now().UTC().Truncate(time.Hour).Add(-time.Hour)
			note := func(key string) model.Event {
				return newEventForTest(key, "alice", at.Unix(), 1, nil, `{"content":"topic"}`, at)
			}
			reply := func(key, target string) model.Event {
				author := "bob"
				if mode == "self" && key == "late_reply" {
					author = "alice"
				}
				return newEventForTest(key, author, at.Unix()+5, 1, [][]string{{"e", target, "", "reply"}}, `{"content":"reply"}`, at)
			}
			insert := func(e model.Event) {
				if err := s.InsertCanonicalEvent(ctx, e, extractTagsFromRaw(t, e.RawJSON), "wss://relay.one", at); err != nil {
					t.Fatal(err)
				}
				if err := h.DeriveEventBundle(ctx, e.ID); err != nil {
					t.Fatal(err)
				}
			}
			assert := func(step string, expected int) {
				for _, table := range []string{"author_activity_daily", "author_hourly_activity"} {
					var got int
					if err := pool.QueryRow(ctx, "SELECT COALESCE(SUM(engagement_received),0) FROM "+table+" WHERE pubkey='alice'").Scan(&got); err != nil {
						t.Fatal(err)
					}
					if got != expected {
						t.Errorf("%s %s engagement got=%d want=%d", step, table, got, expected)
					}
				}
			}
			insert(note("independent"))
			insert(reply("independent_reply", "independent"))
			assert("unrelated", 1)
			before := mode == "parent_first" || mode == "parent_removed" || mode == "removed_reproject" || mode == "self"
			if before {
				insert(note("target"))
			}
			insert(reply("late_reply", "target"))
			if !before {
				insert(note("target"))
			}
			if mode == "unclaimed" {
				reverseEventTx(t, ctx, h, pool, "late_reply")
				if err := h.ProjectReplyCounts(ctx, "late_reply"); err != nil {
					t.Fatal(err)
				}
				assert("absent claims", 1)
				if err := h.ApplyIncrementalAuthorStats(ctx, "late_reply"); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "duplicate_race" || mode == "dirty_failure" || mode == "removed_reproject" {
				if _, err := pool.Exec(ctx, "DELETE FROM pending_profile_stats_recomputes WHERE pubkey IN ('alice','bob'); DELETE FROM pending_author_analytics_recomputes WHERE pubkey IN ('alice','bob')"); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "dirty_failure" {
				if _, err := pool.Exec(ctx, "ALTER TABLE pending_author_analytics_recomputes ADD CONSTRAINT forced_failure CHECK (pubkey<>'bob')"); err != nil {
					t.Fatal(err)
				}
				if err := h.ProjectReplyCounts(ctx, "late_reply"); err == nil {
					t.Fatal("expected queue failure")
				}
				assertScalar(t, ctx, pool, "SELECT COUNT(*) FROM pending_profile_stats_recomputes WHERE pubkey IN ('alice','bob')", 0)
				assertScalar(t, ctx, pool, "SELECT COUNT(*) FROM reply_count_contributions WHERE source_event_id='late_reply' AND target_pubkey IS NULL", 1)
			}
			if mode == "late_and_rederive" {
				if err := h.DeriveEventBundle(ctx, "late_reply"); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "parent_removed" || mode == "removed_reproject" {
				if _, err := pool.Exec(ctx, "DELETE FROM events WHERE id='target'"); err != nil {
					t.Fatal(err)
				}
				if mode == "removed_reproject" {
					if err := h.ProjectReplyCounts(ctx, "late_reply"); err != nil {
						t.Fatal(err)
					}
				}
			}
			if mode == "failed_reproject" {
				if _, err := pool.Exec(ctx, "ALTER TABLE author_hourly_activity ADD CONSTRAINT forced_failure CHECK (engagement_received<=1)"); err != nil {
					t.Fatal(err)
				}
				if err := h.ProjectReplyCounts(ctx, "late_reply"); err == nil {
					t.Fatal("expected write failure")
				}
				assertScalar(t, ctx, pool, "SELECT COUNT(*) FROM reply_count_contributions WHERE source_event_id='late_reply' AND target_pubkey IS NULL", 1)
			}
			if mode == "duplicate_race" {
				result := make(chan error, 8)
				for range 4 {
					go func() { result <- h.ProjectReplyCounts(ctx, "late_reply") }()
					go func() { result <- h.ApplyIncrementalAuthorStats(ctx, "late_reply") }()
				}
				for range 8 {
					if err := <-result; err != nil {
						t.Error(err)
					}
				}
			}
			if mode == "duplicate_race" || mode == "removed_reproject" {
				assertScalar(t, ctx, pool, "SELECT COUNT(*) FROM pending_profile_stats_recomputes WHERE pubkey IN ('alice','bob')", 2)
				assertScalar(t, ctx, pool, "SELECT COUNT(*) FROM pending_author_analytics_recomputes WHERE pubkey IN ('alice','bob')", 2)
			}
			var expected int
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM reply_count_contributions WHERE target_pubkey='alice' AND source_pubkey <> 'alice'").Scan(&expected); err != nil {
				t.Fatal(err)
			}
			want := 1
			if mode == "parent_first" || mode == "parent_removed" || mode == "late_and_rederive" || mode == "duplicate_race" || mode == "unclaimed" {
				want = 2
			}
			if expected != want {
				t.Fatalf("projected recipients got %d want %d", expected, want)
			}
			assert("projected", expected)
			assertScalar(t, ctx, pool, "SELECT COALESCE(SUM(engagement_given),0) FROM author_activity_daily WHERE pubkey='bob'", int64(expected))
			assertScalar(t, ctx, pool, "SELECT COALESCE(SUM(reply_received),0) FROM author_hourly_activity WHERE pubkey='alice'", int64(expected))
			reverseEventTx(t, ctx, h, pool, "late_reply")
			assert("reversed_one", 1)
			reverseEventTx(t, ctx, h, pool, "late_reply")
			assert("duplicate_reversal", 1)
			assertScalar(t, ctx, pool, "SELECT COALESCE(SUM(engagement_given),0) FROM author_activity_daily WHERE pubkey='bob'", 1)
			assertScalar(t, ctx, pool, "SELECT COALESCE(SUM(reply_received),0) FROM author_hourly_activity WHERE pubkey='alice'", 1)
		})
	}
}
