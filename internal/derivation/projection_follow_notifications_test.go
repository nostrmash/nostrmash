package derivation_test

import (
	"context"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestFollowNotificationsCompactReplayAndSeen(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	s := store.NewPostgresStore(pool)
	h := derivation.NewHandlers(pool)
	e := newEventForTest("contact-event", "alice", 100, 3, nil, "", time.Now())
	if err := s.InsertCanonicalEvent(ctx, e, nil, "wss://relay.one", e.FirstSeenAt); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_gain_events(followed_pubkey,follower_pubkey,gained_at)
		VALUES ('bob','alice',100), ('old','alice',100), ('seen','alice',100);
		INSERT INTO primal_notifications VALUES ('1:old:contact-event','old',1,100,'{}');
		DELETE FROM follow_notification_receipts;
		INSERT INTO primal_notification_counts VALUES ('old',1,1);
	`); err != nil {
		t.Fatal(err)
	}
	if err := s.SetNotificationsSeen(ctx, "seen", 100); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 2)
	for range 2 {
		go func() { done <- h.ProjectPrimalNotification(ctx, e.ID) }()
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	assertCount := func(query string, want int) {
		t.Helper()
		var got int
		if err := pool.QueryRow(ctx, query).Scan(&got); err != nil || got != want {
			t.Fatalf("%s: got %d, want %d, err=%v", query, got, want, err)
		}
	}
	assertCount("SELECT count(*) FROM primal_notifications WHERE type=1", 1)
	assertCount("SELECT count(*) FROM follow_notification_receipts", 2)
	assertCount("SELECT count(*) FROM primal_notification_counts WHERE cnt=1 AND pubkey IN ('bob','old')", 2)
	assertCount("SELECT count(*) FROM primal_notification_counts WHERE pubkey='seen' AND cnt>0", 0)

	// A downgraded worker uses RowsAffected to decide whether to count.
	tag, err := pool.Exec(ctx, `INSERT INTO primal_notifications VALUES ('1:bob:contact-event','bob',1,100,'{}') ON CONFLICT DO NOTHING`)
	if err != nil || tag.RowsAffected() != 0 {
		t.Fatalf("legacy worker replay: %v, %v", tag, err)
	}
	if err := s.SetNotificationsSeen(ctx, "bob", 100); err != nil {
		t.Fatal(err)
	}
	if err := h.ProjectPrimalNotification(ctx, e.ID); err != nil {
		t.Fatal(err)
	}
	if err := h.RebuildPrimalNotifications(ctx, 10); err != nil {
		t.Fatal(err)
	}
	assertCount("SELECT count(*) FROM primal_notification_counts WHERE pubkey='bob' AND cnt>0", 0)
	assertCount("SELECT count(*) FROM primal_notifications WHERE type=1", 1)
	history, err := s.ListPrimalNotifications(ctx, "bob", []int{1}, 0, 0, 10, 0)
	if err != nil || len(history) != 1 || history[0].CreatedAt != 100 {
		t.Fatalf("follow history: %v, %v", history, err)
	}
}
