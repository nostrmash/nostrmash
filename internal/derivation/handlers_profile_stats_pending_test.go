package derivation_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/trust"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestGiftWrapDoesNotEnqueueOrRebuildStats(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	pool := setupSchemaPool(t, ctx, dbURL)
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	baseTime := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)

	wrap := newEventForTest(
		"gift_wrap_skip",
		"ephemeral",
		1000,
		1059,
		[][]string{{"p", "alice"}},
		"ciphertext",
		baseTime,
	)
	tags := extractTagsFromRaw(t, wrap.RawJSON)
	if err := pgStore.InsertCanonicalEvent(ctx, wrap, tags, "wss://relay.one", wrap.FirstSeenAt); err != nil {
		t.Fatalf("insert gift wrap: %v", err)
	}

	if err := handlers.MarkAuthorAnalyticsDirty(ctx, wrap.ID); err != nil {
		t.Fatalf("MarkAuthorAnalyticsDirty: %v", err)
	}
	if err := handlers.MarkProfileStatsDirty(ctx, wrap.ID); err != nil {
		t.Fatalf("MarkProfileStatsDirty: %v", err)
	}
	if err := handlers.ApplyIncrementalAuthorStats(ctx, wrap.ID); err != nil {
		t.Fatalf("ApplyIncrementalAuthorStats: %v", err)
	}
	if err := handlers.ProjectAuthorRecentEvent(ctx, wrap.ID); err != nil {
		t.Fatalf("ProjectAuthorRecentEvent: %v", err)
	}

	assertCount := func(query, what string, want int) {
		t.Helper()
		var got int
		if err := pool.QueryRow(ctx, query).Scan(&got); err != nil {
			t.Fatalf("count %s: %v", what, err)
		}
		if got != want {
			t.Fatalf("%s: got %d want %d", what, got, want)
		}
	}
	assertCount(`SELECT COUNT(*) FROM pending_author_analytics_recomputes`, "author analytics queue", 0)
	assertCount(`SELECT COUNT(*) FROM pending_profile_stats_recomputes`, "profile stats queue", 0)
	assertCount(`SELECT COUNT(*) FROM author_recent_events WHERE author_pubkey = 'ephemeral'`, "author recent", 0)
	assertCount(`SELECT COUNT(*) FROM profile_public_stats WHERE pubkey = 'ephemeral'`, "profile stats", 0)

	if _, err := pool.Exec(ctx, `INSERT INTO pending_author_analytics_recomputes (pubkey) VALUES ('ephemeral')`); err != nil {
		t.Fatalf("seed author analytics queue: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pending_profile_stats_recomputes (pubkey) VALUES ('ephemeral')`); err != nil {
		t.Fatalf("seed profile stats queue: %v", err)
	}
	processed, err := handlers.DrainPendingAuthorAnalyticsBatch(ctx, 10)
	if err != nil {
		t.Fatalf("drain author analytics: %v", err)
	}
	if processed != 1 {
		t.Fatalf("author analytics drain processed %d", processed)
	}
	processed, err = handlers.DrainPendingProfileStatsBatch(ctx, 10)
	if err != nil {
		t.Fatalf("drain profile stats: %v", err)
	}
	if processed != 1 {
		t.Fatalf("profile stats drain processed %d", processed)
	}
	assertCount(`SELECT COUNT(*) FROM pending_author_analytics_recomputes`, "author analytics queue after drain", 0)
	assertCount(`SELECT COUNT(*) FROM pending_profile_stats_recomputes`, "profile stats queue after drain", 0)
	assertCount(`SELECT COUNT(*) FROM author_engagement_stats WHERE pubkey = 'ephemeral'`, "engagement stats", 0)
}

func TestPurgeProjectionlessPending_KeepsRealAuthors(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	pool := setupSchemaPool(t, ctx, dbURL)
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	baseTime := time.Date(2026, 8, 2, 12, 0, 0, 0, time.UTC)

	note := newEventForTest("purge_note", "alice", 1000, 1, nil, "hello", baseTime)
	wrap := newEventForTest("purge_wrap", "ephemeral", 1001, 1059, [][]string{{"p", "alice"}}, "ciphertext", baseTime)
	if err := pgStore.InsertCanonicalEvent(ctx, note, nil, "wss://relay.one", note.FirstSeenAt); err != nil {
		t.Fatalf("insert note: %v", err)
	}
	if err := pgStore.InsertCanonicalEvent(ctx, wrap, extractTagsFromRaw(t, wrap.RawJSON), "wss://relay.one", wrap.FirstSeenAt); err != nil {
		t.Fatalf("insert wrap: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO reaction_events (
			event_id, target_event_id, reactor_pubkey, content, created_at, derivation_version, target_pubkey
		) VALUES ($1, $1, 'alice', '+', 1000, 1, 'only_target')
	`, note.ID); err != nil {
		t.Fatalf("insert reaction: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO pending_author_analytics_recomputes (pubkey, marked_at)
		VALUES
			('alice', now() - interval '3 hours'),
			('ephemeral', now() - interval '2 hours'),
			('only_target', now() - interval '1 hour'),
			('claimed_wrap', now() - interval '4 hours')
	`); err != nil {
		t.Fatalf("seed author queue: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE pending_author_analytics_recomputes
		SET claimed_at = now()
		WHERE pubkey = 'claimed_wrap'
	`); err != nil {
		t.Fatalf("claim wrap: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO pending_profile_stats_recomputes (pubkey)
		VALUES ('ephemeral'), ('alice')
	`); err != nil {
		t.Fatalf("seed profile queue: %v", err)
	}

	deleted, err := handlers.PurgeProjectionlessPending(ctx, 100)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("deleted %d, want 2 (author + profile ephemeral rows)", deleted)
	}
	var remaining []string
	rows, err := pool.Query(ctx, `SELECT pubkey FROM pending_author_analytics_recomputes ORDER BY pubkey`)
	if err != nil {
		t.Fatalf("list remaining: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var pubkey string
		if err := rows.Scan(&pubkey); err != nil {
			t.Fatalf("scan remaining: %v", err)
		}
		remaining = append(remaining, pubkey)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read remaining: %v", err)
	}
	want := []string{"alice", "claimed_wrap", "only_target"}
	if len(remaining) != len(want) {
		t.Fatalf("remaining author queue %v, want %v", remaining, want)
	}
	for i := range want {
		if remaining[i] != want[i] {
			t.Fatalf("remaining author queue %v, want %v", remaining, want)
		}
	}
	var profileLeft int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM pending_profile_stats_recomputes WHERE pubkey = 'alice'`).Scan(&profileLeft); err != nil {
		t.Fatalf("count profile queue: %v", err)
	}
	if profileLeft != 1 {
		t.Fatalf("alice profile queue row = %d, want 1", profileLeft)
	}
}

// A follower-only profile with an explicit repair is not projectionless
// for the profile stats worker. Dropping its mark makes the next recount
// queue the same missing header again.
func TestProjectionlessGroomingPreservesForcedFollowerRepair(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "repair-fixture")
	incremental := true
	h := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{
		IncrementalProfilePublicStats: &incremental,
	})
	if _, err := pool.Exec(ctx, `
		INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)
		VALUES ('repair-list','known-follower',3,1,'','','{}');
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		VALUES ('follower-only','known-follower','repair-list',1,1);
		INSERT INTO trust_pubkeys_latest(pubkey,min_hops) VALUES ('known-follower',1);
		INSERT INTO pending_profile_stats_recomputes(pubkey) VALUES ('empty-unforced');
	`); err != nil {
		t.Fatal(err)
	}
	policy := trust.TrustedFollowerPolicy{MaxHops: 3}
	if err := trust.RecountTrustedFollowerCounts(ctx, pool, policy); err != nil {
		t.Fatal(err)
	}
	if deleted, err := h.PurgeProjectionlessPending(ctx, 10); err != nil || deleted != 1 {
		t.Fatalf("want only empty unforced row removed, deleted=%d err=%v", deleted, err)
	}
	if drained, err := h.DrainPendingProfileStatsBatch(ctx, 10); err != nil || drained != 1 {
		t.Fatalf("forced repair drained=%d err=%v", drained, err)
	}
	if err := trust.RecountTrustedFollowerCounts(ctx, pool, policy); err != nil {
		t.Fatal(err)
	}
	var followers, trusted, pending int
	if err := pool.QueryRow(ctx, `
		SELECT follower_count, trusted_follower_count, (SELECT count(*) FROM pending_profile_stats_recomputes)
		FROM profile_public_stats WHERE pubkey='follower-only'
	`).Scan(&followers, &trusted, &pending); err != nil || followers != 1 || trusted != 1 || pending != 0 {
		t.Fatalf("followers=%d trusted=%d pending=%d err=%v", followers, trusted, pending, err)
	}
}

func TestProjectionlessGroomingPreservesProductionSizedForcedBacklog(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "repair-cohort")
	incremental := true
	h := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{
		IncrementalProfilePublicStats: &incremental,
	})
	const targets, batch = 24615, 10
	if _, err := pool.Exec(ctx, `
		INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)
		SELECT 'cohort-list-'||i,'cohort-follower-'||i,3,1,'','','{}'
		FROM generate_series(0,31) i;
		INSERT INTO trust_pubkeys_latest(pubkey,min_hops)
		SELECT 'cohort-follower-'||i,1 FROM generate_series(0,31) i;
		INSERT INTO pending_profile_stats_recomputes(pubkey,marked_at)
		VALUES ('cohort-empty-unforced',now()-interval '1 hour');
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT 'cohort-target-'||i,'cohort-follower-'||(i%32),'cohort-list-'||(i%32),1,1
		FROM generate_series(1,$1::integer) i
	`, targets); err != nil {
		t.Fatal(err)
	}
	policy := trust.TrustedFollowerPolicy{MaxHops: 3}
	if err := trust.RecountTrustedFollowerCounts(ctx, pool, policy); err != nil {
		t.Fatal(err)
	}
	if deleted, err := h.PurgeProjectionlessPending(ctx, 500); err != nil || deleted != 1 {
		t.Fatalf("want only empty unforced row removed, deleted=%d err=%v", deleted, err)
	}
	if drained, err := h.DrainPendingProfileStatsBatch(ctx, batch); err != nil || drained != batch {
		t.Fatalf("initial cohort batch processed=%d err=%v", drained, err)
	}
	if err := trust.RecountTrustedFollowerCounts(ctx, pool, policy); err != nil {
		t.Fatal(err)
	}
	var pending, forced, completed int
	if err := pool.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER(WHERE requires_public_stats),
		       (SELECT count(*) FROM profile_public_stats WHERE follower_count=1 AND trusted_follower_count=1)
		FROM pending_profile_stats_recomputes
	`).Scan(&pending, &forced, &completed); err != nil || pending != targets-batch || forced != pending || completed != batch {
		t.Fatalf("pending=%d forced=%d correctly repaired=%d err=%v", pending, forced, completed, err)
	}
}

func TestAuthorAnalyticsClaim_SkipsRecentlyRefreshedPubkey(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	pool := setupSchemaPool(t, ctx, dbURL)
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	handlers := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{
		SweeperRefreshGap: 3 * time.Minute,
	})
	pgStore := store.NewPostgresStore(pool)
	baseTime := time.Date(2026, 8, 2, 13, 0, 0, 0, time.UTC)
	wrap := newEventForTest("fresh_gap_wrap", "stale_wrap", 1002, 1059, [][]string{{"p", "alice"}}, "ciphertext", baseTime)
	if err := pgStore.InsertCanonicalEvent(ctx, wrap, extractTagsFromRaw(t, wrap.RawJSON), "wss://relay.one", wrap.FirstSeenAt); err != nil {
		t.Fatalf("insert wrap: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO author_engagement_stats (pubkey, window_days) VALUES ('fresh_author', 7)
	`); err != nil {
		t.Fatalf("insert engagement stats: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO pending_author_analytics_recomputes (pubkey, marked_at)
		VALUES ('fresh_author', now() - interval '1 hour'), ('stale_wrap', now() - interval '2 hours')
	`); err != nil {
		t.Fatalf("seed queue: %v", err)
	}

	processed, err := handlers.DrainPendingAuthorAnalyticsBatch(ctx, 10)
	if err != nil {
		t.Fatalf("drain: %v", err)
	}
	if processed != 1 {
		t.Fatalf("processed %d, want 1", processed)
	}
	var left string
	if err := pool.QueryRow(ctx, `SELECT pubkey FROM pending_author_analytics_recomputes`).Scan(&left); err != nil {
		t.Fatalf("remaining pubkey: %v", err)
	}
	if left != "fresh_author" {
		t.Fatalf("remaining pubkey %q, want fresh_author", left)
	}
}

func TestMarkProfileStatsDirty_SkipsKind3(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	pool := setupSchemaPool(t, ctx, dbURL)
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	baseTime := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)

	contactList := newEventForTest(
		"skip_kind3_contacts",
		"alice",
		1000,
		3,
		[][]string{{"p", contactTestKey("bob")}, {"p", contactTestKey("carol")}},
		"",
		baseTime,
	)
	tags := extractTagsFromRaw(t, contactList.RawJSON)
	if err := pgStore.InsertCanonicalEvent(ctx, contactList, tags, "wss://relay.one", contactList.FirstSeenAt); err != nil {
		t.Fatalf("insert contact list: %v", err)
	}

	if err := handlers.MarkProfileStatsDirty(ctx, contactList.ID); err != nil {
		t.Fatalf("MarkProfileStatsDirty kind=3: %v", err)
	}
	var pendingAfterMark int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM pending_profile_stats_recomputes
	`).Scan(&pendingAfterMark); err != nil {
		t.Fatalf("count pending after MarkProfileStatsDirty: %v", err)
	}
	if pendingAfterMark != 0 {
		t.Fatalf("expected MarkProfileStatsDirty to skip kind=3, got %d pending rows", pendingAfterMark)
	}

	if err := handlers.ProjectContactListsLatest(ctx, contactList.ID); err != nil {
		t.Fatalf("ProjectContactListsLatest: %v", err)
	}
	var pendingAfterContactLists int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM pending_profile_stats_recomputes
	`).Scan(&pendingAfterContactLists); err != nil {
		t.Fatalf("count pending after ProjectContactListsLatest: %v", err)
	}
	if pendingAfterContactLists != 3 {
		t.Fatalf("expected contact-list projection to mark alice+bob+carol, got %d pending rows", pendingAfterContactLists)
	}
}

// A republished contact list keeps most of its follows. Only the author and
// the follows that were added or removed can have different stats.
func TestProjectContactListsLatest_RewriteMarksOnlyChangedFollows(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	baseTime := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)

	project := func(id string, createdAt int64, follows ...string) {
		t.Helper()
		tags := make([][]string, 0, len(follows))
		for _, followed := range follows {
			tags = append(tags, []string{"p", followed})
		}
		event := newEventForTest(id, contactTestKey("alice"), createdAt, 3, tags, "", baseTime)
		if err := pgStore.InsertCanonicalEvent(ctx, event, extractTagsFromRaw(t, event.RawJSON), "wss://relay.one", event.FirstSeenAt); err != nil {
			t.Fatalf("insert contact list %s: %v", id, err)
		}
		if err := handlers.ProjectContactListsLatest(ctx, event.ID); err != nil {
			t.Fatalf("project contact list %s: %v", id, err)
		}
	}
	pending := func() []string {
		t.Helper()
		rows, err := pool.Query(ctx, `SELECT pubkey FROM pending_profile_stats_recomputes ORDER BY pubkey`)
		if err != nil {
			t.Fatal(err)
		}
		pubkeys, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		return pubkeys
	}

	project("contacts_v1", 1000, contactTestKey("bob"), contactTestKey("carol"), contactTestKey("erin"))
	if got := pending(); !slices.Equal(got, []string{contactTestKey("alice"), contactTestKey("bob"), contactTestKey("carol"), contactTestKey("erin")}) {
		t.Fatalf("first list marked %v, want the author and every follow", got)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM pending_profile_stats_recomputes`); err != nil {
		t.Fatal(err)
	}
	// A missing public-stat baseline requests absolute repair. An existing
	// unclaimed repair already covers the next graph change.
	var bobMarked, daveMarked time.Time
	var bobTuple string
	if err := pool.QueryRow(ctx, `
		INSERT INTO pending_profile_stats_recomputes (pubkey, marked_at, requires_public_stats)
		VALUES ($1, clock_timestamp() - interval '1 minute', true) RETURNING marked_at, xmin::text
	`, contactTestKey("bob")).Scan(&bobMarked, &bobTuple); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `
		INSERT INTO pending_profile_stats_recomputes (pubkey, marked_at, claim_token, claimed_at, requires_public_stats)
		VALUES ($1, clock_timestamp() + interval '1 minute', gen_random_uuid(), clock_timestamp(), true)
		RETURNING marked_at
	`, contactTestKey("dave")).Scan(&daveMarked); err != nil {
		t.Fatal(err)
	}

	// Drops bob, keeps carol and erin, adds dave.
	project("contacts_v2", 2000, contactTestKey("carol"), contactTestKey("erin"), contactTestKey("dave"))
	if got := pending(); !slices.Equal(got, []string{contactTestKey("alice"), contactTestKey("bob"), contactTestKey("dave")}) {
		t.Fatalf("rewrite marked %v, want [alice bob dave]", got)
	}
	var marked time.Time
	var tuple string
	if err := pool.QueryRow(ctx, "SELECT marked_at, xmin::text FROM pending_profile_stats_recomputes WHERE pubkey=$1",
		contactTestKey("bob")).Scan(&marked, &tuple); err != nil || !marked.Equal(bobMarked) || tuple != bobTuple {
		t.Fatalf("unclaimed contact-list target was rewritten: marked=%s tuple=%s err=%v", marked, tuple, err)
	}
	var repair bool
	if err := pool.QueryRow(ctx, "SELECT requires_public_stats FROM pending_profile_stats_recomputes WHERE pubkey=$1",
		contactTestKey("bob")).Scan(&repair); err != nil || !repair {
		t.Fatalf("pending absolute repair was lost: repair=%t err=%v", repair, err)
	}
	if err := pool.QueryRow(ctx, "SELECT marked_at, requires_public_stats FROM pending_profile_stats_recomputes WHERE pubkey=$1",
		contactTestKey("dave")).Scan(&marked, &repair); err != nil || !marked.After(daveMarked) || !repair {
		t.Fatalf("claimed contact-list target lost its new generation or repair request: marked=%s repair=%t err=%v", marked, repair, err)
	}
	var edges int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM follower_edges WHERE follower_pubkey = '`+contactTestKey("alice")+`'`).Scan(&edges); err != nil || edges != 3 {
		t.Fatalf("alice has %d follower edges after the rewrite, want 3 (error %v)", edges, err)
	}
}

func TestDeriveEventBundle_Kind3MarksProfileStatsViaContactListsOnly(t *testing.T) {
	ctx := context.Background()
	dbURL := testDatabaseURL(t)
	pool := setupSchemaPool(t, ctx, dbURL)
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	baseTime := time.Date(2026, 8, 1, 12, 5, 0, 0, time.UTC)

	contactList := newEventForTest(
		"bundle_kind3_contacts",
		contactTestKey("alice"),
		1100,
		3,
		[][]string{{"p", contactTestKey("bob")}},
		"",
		baseTime,
	)
	tags := extractTagsFromRaw(t, contactList.RawJSON)
	if err := pgStore.InsertCanonicalEvent(ctx, contactList, tags, "wss://relay.one", contactList.FirstSeenAt); err != nil {
		t.Fatalf("insert contact list: %v", err)
	}
	if err := handlers.DeriveEventBundle(ctx, contactList.ID); err != nil {
		t.Fatalf("DeriveEventBundle: %v", err)
	}

	rows, err := pool.Query(ctx, `
		SELECT pubkey FROM pending_profile_stats_recomputes ORDER BY pubkey
	`)
	if err != nil {
		t.Fatalf("query pending profile stats: %v", err)
	}
	defer rows.Close()
	var pubkeys []string
	for rows.Next() {
		var pubkey string
		if err := rows.Scan(&pubkey); err != nil {
			t.Fatalf("scan pending pubkey: %v", err)
		}
		pubkeys = append(pubkeys, pubkey)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read pending pubkeys: %v", err)
	}
	if len(pubkeys) != 2 || pubkeys[0] != contactTestKey("alice") || pubkeys[1] != contactTestKey("bob") {
		t.Fatalf("unexpected pending pubkeys after kind=3 bundle: %v", pubkeys)
	}
}

func TestProfileStatsDrain_SkipsBusyLocksAndRecoversAbandonedClaim(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	baseTime := time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)
	for _, pubkey := range []string{"stats_busy", "stats_free_a", "stats_free_b"} {
		event := newEventForTest("note_"+pubkey, pubkey, baseTime.Unix(), 1, nil, "hello", baseTime)
		if err := pgStore.InsertCanonicalEvent(ctx, event, nil, "wss://relay.one", event.FirstSeenAt); err != nil {
			t.Fatalf("insert %s: %v", pubkey, err)
		}
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO pending_profile_stats_recomputes (pubkey, marked_at)
		VALUES
			('stats_busy', now() - interval '3 hours'),
			('stats_free_a', now() - interval '2 hours'),
			('stats_free_b', now() - interval '1 hour')
	`); err != nil {
		t.Fatalf("seed profile queue: %v", err)
	}
	var markedAt time.Time
	if err := pool.QueryRow(ctx, `
		SELECT marked_at FROM pending_profile_stats_recomputes WHERE pubkey = 'stats_busy'
	`).Scan(&markedAt); err != nil {
		t.Fatalf("read busy marked_at: %v", err)
	}

	holder, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire lock holder: %v", err)
	}
	defer holder.Release()
	lockTx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatalf("begin lock holder: %v", err)
	}
	defer func() { _ = lockTx.Rollback(ctx) }()
	if _, err := lockTx.Exec(ctx, `
		SELECT pg_advisory_xact_lock(
			hashtextextended($1, 0) # hashtextextended($2, 1)
		)
	`, "stats_busy", "profile_discovery_stats"); err != nil {
		t.Fatalf("hold discovery lock: %v", err)
	}

	drain := func(t *testing.T, h *derivation.Handlers) (int, error) {
		t.Helper()
		drainCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		type result struct {
			n   int
			err error
		}
		out := make(chan result, 2)
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				n, err := h.DrainPendingProfileStatsBatch(drainCtx, 10)
				out <- result{n, err}
			}()
		}
		wg.Wait()
		close(out)
		processed := 0
		var first error
		for item := range out {
			processed += item.n
			if item.err != nil && first == nil {
				first = item.err
			}
		}
		return processed, first
	}

	processed, err := drain(t, handlers)
	if err != nil {
		t.Fatalf("overlapping drain: %v", err)
	}
	if processed != 2 {
		t.Fatalf("overlapping drain processed %d, want 2", processed)
	}
	var busyMarked time.Time
	var busyClaimed bool
	if err := pool.QueryRow(ctx, `
		SELECT marked_at, claimed_at IS NOT NULL
		FROM pending_profile_stats_recomputes
		WHERE pubkey = 'stats_busy'
	`).Scan(&busyMarked, &busyClaimed); err != nil {
		t.Fatalf("read busy claim: %v", err)
	}
	if !busyMarked.Equal(markedAt) || busyClaimed {
		t.Fatalf("busy row marked=%s claimed=%v, want marked unchanged and unclaimed", busyMarked, busyClaimed)
	}
	var freeLeft int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM pending_profile_stats_recomputes
		WHERE pubkey IN ('stats_free_a', 'stats_free_b')
	`).Scan(&freeLeft); err != nil {
		t.Fatalf("count free rows: %v", err)
	}
	if freeLeft != 0 {
		t.Fatalf("free rows left = %d", freeLeft)
	}

	restarted := derivation.NewHandlers(pool)
	processed, err = drain(t, restarted)
	if err != nil {
		t.Fatalf("restarted drain: %v", err)
	}
	if processed != 0 {
		t.Fatalf("restarted drain processed %d, want 0 while the projection lock is held", processed)
	}
	if err := lockTx.Rollback(ctx); err != nil {
		t.Fatalf("release discovery lock: %v", err)
	}
	processed, err = drain(t, restarted)
	if err != nil || processed != 1 {
		t.Fatalf("drain after unlock processed %d, want 1 without waiting for a lease: %v", processed, err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO pending_profile_stats_recomputes (pubkey, marked_at, claimed_at, claim_token)
		VALUES ('stats_busy', $1, now(), gen_random_uuid())
	`, markedAt); err != nil {
		t.Fatal(err)
	}
	processed, err = drain(t, restarted)
	if err != nil || processed != 0 {
		t.Fatalf("drain took work from a valid claim: %d, %v", processed, err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE pending_profile_stats_recomputes
		SET claimed_at = now() - interval '6 minutes'
		WHERE pubkey = 'stats_busy'
	`); err != nil {
		t.Fatal(err)
	}
	processed, err = drain(t, restarted)
	if err != nil || processed != 1 {
		t.Fatalf("drain failed to recover expired claim: %d, %v", processed, err)
	}
	var left int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pending_profile_stats_recomputes`).Scan(&left); err != nil {
		t.Fatalf("count queue: %v", err)
	}
	if left != 0 {
		t.Fatalf("queue left = %d", left)
	}
}

func TestProfileStatsDrain_CheckViolationDoesNotBlockTheQueue(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")

	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	now := time.Now().UTC()
	for _, pubkey := range []string{"poison_profile", "healthy_profile"} {
		event := newEventForTest("note_"+pubkey, pubkey, now.Add(-time.Hour).Unix(), 1, nil, "hello", now)
		if err := pgStore.InsertCanonicalEvent(ctx, event, extractTagsFromRaw(t, event.RawJSON), "wss://relay.one", event.FirstSeenAt); err != nil {
			t.Fatalf("insert %s: %v", pubkey, err)
		}
		if err := handlers.DeriveEventBundle(ctx, event.ID); err != nil {
			t.Fatalf("derive %s: %v", pubkey, err)
		}
	}
	if _, err := pool.Exec(ctx, `DELETE FROM pending_profile_stats_recomputes`); err != nil {
		t.Fatalf("clear queue: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO pending_profile_stats_recomputes (pubkey, marked_at)
		VALUES
			('poison_profile', now() - interval '2 hours'),
			('healthy_profile', now() - interval '1 hour')
	`); err != nil {
		t.Fatalf("seed queue: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		ALTER TABLE profile_discovery_stats
		ADD CONSTRAINT profile_discovery_stats_test_poison
		CHECK (pubkey <> 'poison_profile')
	`); err != nil {
		t.Fatalf("add poison check: %v", err)
	}

	processed, err := handlers.DrainPendingProfileStatsBatch(ctx, 2)
	if err == nil {
		t.Fatal("expected the poison rebuild to fail")
	}
	if processed != 1 {
		t.Fatalf("processed %d, want the healthy profile to be rebuilt in the same batch", processed)
	}

	var poisonClaimed bool
	if err := pool.QueryRow(ctx, `
		SELECT claimed_at IS NOT NULL
		FROM pending_profile_stats_recomputes
		WHERE pubkey = 'poison_profile'
	`).Scan(&poisonClaimed); err != nil {
		t.Fatalf("read poison claim: %v", err)
	}
	if !poisonClaimed {
		t.Fatal("expected the poison claim to stay leased")
	}
	var healthyLeft int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM pending_profile_stats_recomputes WHERE pubkey = 'healthy_profile'
	`).Scan(&healthyLeft); err != nil {
		t.Fatalf("count healthy queue: %v", err)
	}
	if healthyLeft != 0 {
		t.Fatalf("healthy profile still queued")
	}
	var healthyPosts int64
	if err := pool.QueryRow(ctx, `
		SELECT recent_post_count FROM profile_discovery_stats WHERE pubkey = 'healthy_profile'
	`).Scan(&healthyPosts); err != nil {
		t.Fatalf("read healthy discovery row: %v", err)
	}
	if healthyPosts != 1 {
		t.Fatalf("healthy recent_post_count=%d, want 1", healthyPosts)
	}
}
