package derivation_test

import (
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestNewLossSurvivesFirstLossRetentionDeadline(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	now := time.Now().UTC()
	follower, target := strings.Repeat("a", 64), strings.Repeat("b", 64)
	project := func(id string, at time.Time, follows bool) {
		t.Helper()
		var tags [][]string
		if follows {
			tags = [][]string{{"p", target}}
		}
		event := newEventForTest(id, follower, at.Unix(), 3, tags, "", now)
		if err := insertEvents(t, ctx, pgStore, event); err != nil {
			t.Fatal(err)
		}
		if err := handlers.UpdateReplaceableState(ctx, id); err != nil {
			t.Fatal(err)
		}
		if err := handlers.ProjectContactListsLatest(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	first := now.Add(-36 * 24 * time.Hour)
	project("loss-follow", first.Add(-time.Hour), true)
	project("loss-first", first, false)
	result, err := pool.Exec(ctx, "UPDATE follower_loss_events SET created_at=$1 WHERE followed_pubkey=$2 AND follower_pubkey=$3",
		first, target, follower)
	if err != nil || result.RowsAffected() != 1 {
		t.Fatalf("age first loss: rows=%d err=%v", result.RowsAffected(), err)
	}
	project("loss-regain", now.Add(-3*24*time.Hour), true)
	newLoss := now.Add(-2 * 24 * time.Hour)
	project("loss-new", newLoss, false)
	if err := handlers.RefreshEcosystemDailyRollup(ctx); err != nil {
		t.Fatal(err)
	}
	var lostAt int64
	var recordedAt time.Time
	readLoss := func() {
		t.Helper()
		if err := pool.QueryRow(ctx, "SELECT lost_at, created_at FROM follower_loss_events WHERE followed_pubkey=$1 AND follower_pubkey=$2",
			target, follower).Scan(&lostAt, &recordedAt); err != nil || lostAt != newLoss.Unix() || recordedAt.Before(now.Add(-time.Second)) {
			t.Fatalf("latest loss %d recorded %s: %v", lostAt, recordedAt, err)
		}
	}
	readLoss()
	recorded := recordedAt
	for _, id := range []string{"loss-new", "loss-first"} {
		if err := handlers.ProjectContactListsLatest(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	project("loss-same-time", newLoss, false)
	readLoss()
	if !recordedAt.Equal(recorded) {
		t.Fatalf("duplicate, stale or tied loss moved retention clock: %v → %v", recorded, recordedAt)
	}

	project("loss-second-regain", now.Add(-time.Hour), true)
	var gainSource string
	if err := pool.QueryRow(ctx, `
		SELECT source_event_id FROM follower_gain_events
		WHERE followed_pubkey=$1 AND follower_pubkey=$2
	`, target, follower).Scan(&gainSource); err != nil || gainSource != "loss-regain" {
		t.Fatalf("first observed gain changed: %q, %v", gainSource, err)
	}
	readLoss()
	if !recordedAt.Equal(recorded) {
		t.Fatalf("regain changed the prior loss retention clock: %v → %v", recorded, recordedAt)
	}
	ageResult, err := pool.Exec(ctx, `
		UPDATE follower_loss_events SET created_at=now()-interval '35 days 1 second'
		WHERE followed_pubkey=$1 AND follower_pubkey=$2
	`, target, follower)
	if err != nil || ageResult.RowsAffected() != 1 {
		t.Fatalf("age refreshed loss: rows=%d err=%v", ageResult.RowsAffected(), err)
	}
	// This fixture runs both sides of the 35-day boundary on one UTC day.
	// Reset its completed-day marker so the second call runs the daily prune.
	if _, err := pool.Exec(ctx, `DELETE FROM ecosystem_daily_rollup WHERE day=$1::date`,
		time.Now().UTC().AddDate(0, 0, -1).Format("2006-01-02")); err != nil {
		t.Fatal(err)
	}
	assertLossAbsent := func(stage string) {
		t.Helper()
		var exists bool
		if err := pool.QueryRow(ctx, `
			SELECT EXISTS(SELECT FROM follower_loss_events WHERE followed_pubkey=$1 AND follower_pubkey=$2)
		`, target, follower).Scan(&exists); err != nil || exists {
			t.Fatalf("%s: expired loss exists=%t, err=%v", stage, exists, err)
		}
	}
	if err := handlers.RefreshEcosystemDailyRollup(ctx); err != nil {
		t.Fatal(err)
	}
	assertLossAbsent("daily prune")
	if err := handlers.ProjectContactListsLatest(ctx, "loss-new"); err != nil {
		t.Fatal(err)
	}
	assertLossAbsent("stale replay")
}
