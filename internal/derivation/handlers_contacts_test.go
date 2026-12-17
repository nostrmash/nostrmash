package derivation_test

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestProjectContactListsLatest_DerivesFollowerEdgesFromLatestList(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	pool := setupSchemaPool(t, ctx, dbURL)
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	baseTime := time.Date(2026, 4, 5, 10, 0, 0, 0, time.UTC)

	firstTags := [][]string{
		{"p", contactTestKey("bob")},
		{"p", contactTestKey("carol")},
	}
	first := newEventForTest(
		"contact_evt_1",
		contactTestKey("alice"),
		1000,
		3,
		firstTags,
		`{"content":"contacts1"}`,
		baseTime,
	)
	secondTags := [][]string{
		{"p", contactTestKey("carol")},
	}
	second := newEventForTest(
		"contact_evt_2",
		contactTestKey("alice"),
		1001,
		3,
		secondTags,
		`{"content":"contacts2"}`,
		baseTime.Add(1*time.Second),
	)
	insertFixtures := []struct {
		event model.Event
		tags  [][]string
	}{
		{event: first, tags: firstTags},
		{event: second, tags: secondTags},
	}
	for _, fixture := range insertFixtures {
		if err := pgStore.InsertCanonicalEvent(ctx, fixture.event, fixture.tags, "wss://relay.one", fixture.event.FirstSeenAt); err != nil {
			t.Fatalf("insert event %s: %v", fixture.event.ID, err)
		}
	}

	if err := handlers.ProjectContactListsLatest(ctx, first.ID); err != nil {
		t.Fatalf("project first contact list: %v", err)
	}
	bobFollowers, err := pgStore.GetFollowersByPubkey(ctx, contactTestKey("bob"), 20)
	if err != nil {
		t.Fatalf("get bob followers after first projection: %v", err)
	}
	if len(bobFollowers) != 1 {
		t.Fatalf("expected bob to have one follower after first projection, got %d", len(bobFollowers))
	}

	if err := handlers.ProjectContactListsLatest(ctx, second.ID); err != nil {
		t.Fatalf("project second contact list: %v", err)
	}
	bobFollowers, err = pgStore.GetFollowersByPubkey(ctx, contactTestKey("bob"), 20)
	if err != nil {
		t.Fatalf("get bob followers after replacement: %v", err)
	}
	if len(bobFollowers) != 0 {
		t.Fatalf("expected bob followers to be removed after replacement, got %d", len(bobFollowers))
	}

	carolFollowers, err := pgStore.GetFollowersByPubkey(ctx, contactTestKey("carol"), 20)
	if err != nil {
		t.Fatalf("get carol followers after replacement: %v", err)
	}
	if len(carolFollowers) != 1 {
		t.Fatalf("expected carol to have one follower, got %d", len(carolFollowers))
	}
	var followerRow struct {
		FollowerPubkey string `json:"follower_pubkey"`
		SourceEventID  string `json:"source_event_id"`
	}
	if err := json.Unmarshal(carolFollowers[0], &followerRow); err != nil {
		t.Fatalf("decode follower row: %v", err)
	}
	if followerRow.FollowerPubkey != contactTestKey("alice") || followerRow.SourceEventID != second.ID {
		t.Fatalf("unexpected follower row: %+v", followerRow)
	}
}

func TestProjectContactListsLatest_HistoricalImportSkipsFollowerGains(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	now := time.Now().UTC()
	oldCreatedAt := now.Add(-200 * time.Hour).Unix()

	oldList := newEventForTest("hist_old", contactTestKey("alice"), oldCreatedAt, 3, [][]string{{"p", contactTestKey("bob")}, {"p", contactTestKey("carol")}}, "", now)
	editedList := newEventForTest("hist_new", contactTestKey("alice"), now.Unix(), 3, [][]string{{"p", contactTestKey("bob")}, {"p", contactTestKey("eve")}}, "", now)
	recentList := newEventForTest("recent_list", contactTestKey("dave"), now.Unix(), 3, [][]string{{"p", contactTestKey("frank")}}, "", now)
	for _, event := range []model.Event{oldList, editedList, recentList} {
		tags := extractTagsFromRaw(t, event.RawJSON)
		if err := pgStore.InsertCanonicalEvent(ctx, event, tags, "wss://relay.one", event.FirstSeenAt); err != nil {
			t.Fatalf("insert %s: %v", event.ID, err)
		}
	}

	if err := handlers.ProjectContactListsLatest(ctx, oldList.ID); err != nil {
		t.Fatalf("project old list: %v", err)
	}
	drainPendingProfileStatsForTest(t, ctx, handlers)
	if gains := countFollowerGains(t, ctx, pool, contactTestKey("alice")); gains != 0 {
		t.Fatalf("historical import gains = %d, want 0", gains)
	}
	if followers := countFollowerEdges(t, ctx, pool, contactTestKey("bob")); followers != 1 {
		t.Fatalf("bob followers after historical import = %d, want 1", followers)
	}
	if count := profileFollowerCount(t, ctx, pool, contactTestKey("bob")); count != 1 {
		t.Fatalf("bob follower_count = %d, want 1", count)
	}

	if err := handlers.ProjectContactListsLatest(ctx, editedList.ID); err != nil {
		t.Fatalf("project edited list: %v", err)
	}
	drainPendingProfileStatsForTest(t, ctx, handlers)
	if gains := countFollowerGains(t, ctx, pool, contactTestKey("alice")); gains != 1 {
		t.Fatalf("edited list gains = %d, want 1", gains)
	}
	var gained string
	if err := pool.QueryRow(ctx, `SELECT followed_pubkey FROM follower_gain_events WHERE follower_pubkey = '`+contactTestKey("alice")+`'`).Scan(&gained); err != nil {
		t.Fatalf("read gain: %v", err)
	}
	if gained != contactTestKey("eve") {
		t.Fatalf("gained pubkey = %q, want eve", gained)
	}
	if followers := countFollowerEdges(t, ctx, pool, contactTestKey("carol")); followers != 0 {
		t.Fatalf("carol followers after edit = %d, want 0", followers)
	}

	if err := handlers.ProjectContactListsLatest(ctx, recentList.ID); err != nil {
		t.Fatalf("project recent list: %v", err)
	}
	if gains := countFollowerGains(t, ctx, pool, contactTestKey("dave")); gains != 0 {
		t.Fatalf("recent first list gains = %d, want 0", gains)
	}
}

func countFollowerGains(t *testing.T, ctx context.Context, pool *pgxpool.Pool, follower string) int {
	t.Helper()
	return queryInt(t, ctx, pool, `SELECT COUNT(*) FROM follower_gain_events WHERE follower_pubkey = $1`, follower)
}

func countFollowerEdges(t *testing.T, ctx context.Context, pool *pgxpool.Pool, followed string) int {
	t.Helper()
	return queryInt(t, ctx, pool, `SELECT COUNT(*) FROM follower_edges WHERE followed_pubkey = $1`, followed)
}

func profileFollowerCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pubkey string) int {
	t.Helper()
	return queryInt(t, ctx, pool, `SELECT follower_count FROM profile_public_stats WHERE pubkey = $1`, pubkey)
}

func queryInt(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, arg string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, sql, arg).Scan(&n); err != nil {
		t.Fatalf("query %s: %v", sql, err)
	}
	return n
}

func TestContactListGraphRollbackAndConcurrentRepair(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	handlers := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{
		IncrementalProfilePublicStats: boolPtr(true),
	})
	db := store.NewPostgresStore(pool)
	now := time.Now().UTC().Truncate(time.Second)
	author := contactTestKey("a")
	target := contactTestKey("t")
	event := func(id, key string, offset int64, tags [][]string) model.Event {
		t.Helper()
		e := newEventForTest(id, key, now.Unix()+offset, 3, tags, "", now)
		if err := db.InsertCanonicalEvent(ctx, e, tags, "wss://relay.one", now); err != nil {
			t.Fatal(err)
		}
		return e
	}
	project := func(e model.Event) {
		t.Helper()
		if err := handlers.UpdateReplaceableState(ctx, e.ID); err != nil {
			t.Fatal(err)
		}
		if err := handlers.ProjectContactListsLatest(ctx, e.ID); err != nil {
			t.Fatal(err)
		}
	}
	assertStats := func(wantStatus string, wantCount int64) {
		t.Helper()
		stats, err := db.GetProfilePublicStatsByPubkey(ctx, target)
		if err != nil || stats.Availability != wantStatus || stats.FollowerCount != wantCount {
			t.Fatalf("stats %#v, want %s and count %d (err %v)", stats, wantStatus, wantCount, err)
		}
	}

	assertStats("unknown", 0)
	old := event("z-initial", author, -4, [][]string{
		{"p", target}, {"p", target}, {"p", author}, {"p", "invalid"}, {"p", " " + target},
	})
	project(old)
	assertStats("pending", 0)
	drainPendingProfileStatsForTest(t, ctx, handlers)
	assertStats("ready", 1)
	if got := countFollowerGains(t, ctx, pool, author); got != 0 {
		t.Fatalf("first observation produced %d gains", got)
	}
	if got := countFollowerEdges(t, ctx, pool, author); got != 0 {
		t.Fatalf("projected a self-edge: %d", got)
	}

	tie := event("a-tie", author, -4, nil)
	project(tie)
	assertStats("ready", 0)
	project(old)
	assertStats("ready", 0)
	tombstoneEvent(t, ctx, pool, author, tie.ID, "tomb-contact-tie", now.Unix())
	// Repair restores the prior canonical event. It was already applied once
	// and must contribute its edges again without generating a new gain.
	if _, err := pool.Exec(ctx, `
		UPDATE replaceable_state SET event_id = $1, created_at = $2
		WHERE pubkey = $3 AND kind = 3 AND d_tag = ''
	`, old.ID, old.CreatedAt, author); err != nil {
		t.Fatal(err)
	}
	project(old)
	assertStats("ready", 1)
	if got := countFollowerGains(t, ctx, pool, author); got != 0 {
		t.Fatalf("equal-time replacement or rollback produced %d gains", got)
	}

	empty := event("empty-forward", author, -3, nil)
	retained := event("retain-forward", author, -2, [][]string{{"p", target}})
	project(empty)
	assertStats("ready", 0)
	project(retained)
	assertStats("ready", 1)
	if got := countFollowerGains(t, ctx, pool, author); got != 1 {
		t.Fatalf("transition from a known empty list produced %d gains, want one", got)
	}
	version := event("next-version", author, -1, [][]string{{"p", target}})
	project(version)
	if _, err := pool.Exec(ctx, `DELETE FROM events WHERE id = $1`, retained.ID); err != nil {
		t.Fatal(err)
	}
	var source string
	if err := pool.QueryRow(ctx, `
		SELECT source_event_id FROM follower_edges WHERE follower_pubkey = $1 AND followed_pubkey = $2
	`, author, target).Scan(&source); err != nil || source != version.ID {
		t.Fatalf("surviving edge source %s, want %s (err %v)", source, version.ID, err)
	}

	// Several concurrent authors share one target whose header is missing.
	if _, err := pool.Exec(ctx, `DELETE FROM profile_public_stats WHERE pubkey = $1`, target); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 6)
	for i := range cap(done) {
		id := "other-" + strconv.Itoa(i)
		e := event(id, contactTestKey(id), -1, [][]string{{"p", target}})
		go func() { done <- handlers.ProjectContactListsLatest(ctx, e.ID) }()
	}
	for range cap(done) {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	assertStats("pending", 0)
	drainPendingProfileStatsForTest(t, ctx, handlers)
	assertStats("ready", 1+int64(cap(done)))
}
