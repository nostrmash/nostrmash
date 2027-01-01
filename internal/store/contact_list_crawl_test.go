package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSeedContactListCrawl_TrustSeedsBeforeAuthors(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	s := NewPostgresStore(pool)

	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_seeds (pubkey, is_active) VALUES
			('active-seed', true),
			('inactive-seed', false)
	`); err != nil {
		t.Fatalf("insert trust seeds: %v", err)
	}
	insertProfileStats(t, ctx, pool, "author-1", 1, 100)

	inserted, err := s.SeedContactListCrawl(ctx, 1, time.Hour, 100)
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	if inserted != 1 {
		t.Fatalf("inserted = %d, want 1", inserted)
	}
	if got := crawlHop(t, ctx, pool, "active-seed"); got != 0 {
		t.Fatalf("active seed hop = %d, want 0", got)
	}
	if crawlExists(t, ctx, pool, "inactive-seed") {
		t.Fatal("inactive seed was queued")
	}
	if crawlExists(t, ctx, pool, "author-1") {
		t.Fatal("author was queued before trust seeds were exhausted")
	}

	inserted, err = s.SeedContactListCrawl(ctx, 1, time.Hour, 100)
	if err != nil {
		t.Fatalf("seed authors: %v", err)
	}
	if inserted != 1 || !crawlExists(t, ctx, pool, "author-1") {
		t.Fatalf("author inserted = %d queued = %v", inserted, crawlExists(t, ctx, pool, "author-1"))
	}
}

func TestSeedContactListCrawl_CursorAndRescan(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	s := NewPostgresStore(pool)

	insertProfileStats(t, ctx, pool, "author-a", 1, 300)
	insertProfileStats(t, ctx, pool, "author-b", 1, 200)
	insertProfileStats(t, ctx, pool, "author-c", 1, 100)
	insertProfileStats(t, ctx, pool, "quiet", 0, 800)
	insertCrawlEvent(t, ctx, pool, "evt-listed", "listed", 3, `{"id":"evt-listed"}`)
	if _, err := pool.Exec(ctx, `
		INSERT INTO contact_lists_latest (pubkey, event_id, created_at, contacts_json, derivation_version)
		VALUES ('listed', 'evt-listed', 1, '[]', 1)
	`); err != nil {
		t.Fatalf("insert contact list: %v", err)
	}
	insertProfileStats(t, ctx, pool, "listed", 1, 900)

	for i := 0; i < 3; i++ {
		inserted, err := s.SeedContactListCrawl(ctx, 1, time.Hour, 100)
		if err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
		if inserted != 1 {
			t.Fatalf("seed %d inserted = %d, want 1", i, inserted)
		}
	}
	for _, pubkey := range []string{"author-a", "author-b", "author-c"} {
		if !crawlExists(t, ctx, pool, pubkey) {
			t.Fatalf("expected %s to be queued", pubkey)
		}
	}
	if crawlExists(t, ctx, pool, "quiet") || crawlExists(t, ctx, pool, "listed") {
		t.Fatal("queued an author with no notes or an author who already has a contact list")
	}

	inserted, err := s.SeedContactListCrawl(ctx, 1, time.Hour, 100)
	if err != nil {
		t.Fatalf("exhaust seed: %v", err)
	}
	if inserted != 0 {
		t.Fatalf("exhaust inserted = %d, want 0", inserted)
	}
	var nextSeed time.Time
	if err := pool.QueryRow(ctx, `SELECT next_seed_at FROM contact_list_crawl_cursor WHERE id = 1`).Scan(&nextSeed); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	if !nextSeed.After(time.Now().Add(30 * time.Minute)) {
		t.Fatalf("next_seed_at = %s, want a rescan pause", nextSeed)
	}

	insertProfileStats(t, ctx, pool, "author-new", 1, 600)
	inserted, err = s.SeedContactListCrawl(ctx, 1, time.Hour, 100)
	if err != nil {
		t.Fatalf("seed during pause: %v", err)
	}
	if inserted != 0 || crawlExists(t, ctx, pool, "author-new") {
		t.Fatal("seeded a new author during the rescan pause")
	}

	if _, err := pool.Exec(ctx, `
		UPDATE contact_list_crawl_cursor
		SET next_seed_at = now() - interval '1 minute',
		    recent_activity_at = NULL,
		    pubkey = '',
		    in_null_activity = false
	`); err != nil {
		t.Fatalf("reset cursor: %v", err)
	}
	inserted, err = s.SeedContactListCrawl(ctx, 1, time.Hour, 100)
	if err != nil {
		t.Fatalf("seed after rescan: %v", err)
	}
	if inserted != 1 || !crawlExists(t, ctx, pool, "author-new") {
		t.Fatalf("after rescan inserted=%d author-new queued=%v", inserted, crawlExists(t, ctx, pool, "author-new"))
	}
}

func TestClaimContactListCrawl_LowestHopFirstAndLease(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	s := NewPostgresStore(pool)

	if _, err := pool.Exec(ctx, `
		INSERT INTO contact_list_crawl (pubkey, hop, next_eligible_at) VALUES
			('hop-two', 2, now() - interval '1 minute'),
			('hop-zero', 0, now() - interval '1 minute'),
			('hop-later', 0, now() + interval '1 hour'),
			('hop-one', 1, now() - interval '1 minute')
	`); err != nil {
		t.Fatalf("insert queue: %v", err)
	}

	first, err := s.ClaimContactListCrawl(ctx, 1, time.Hour)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if len(first) != 1 || first[0].Pubkey != "hop-zero" || first[0].Hop != 0 {
		t.Fatalf("first claim = %+v, want hop-zero", first)
	}
	second, err := s.ClaimContactListCrawl(ctx, 1, time.Hour)
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if len(second) != 1 || second[0].Pubkey != "hop-one" {
		t.Fatalf("second claim = %+v, want hop-one", second)
	}
	third, err := s.ClaimContactListCrawl(ctx, 1, time.Hour)
	if err != nil {
		t.Fatalf("third claim: %v", err)
	}
	if len(third) != 1 || third[0].Pubkey != "hop-two" {
		t.Fatalf("third claim = %+v, want hop-two", third)
	}
	fourth, err := s.ClaimContactListCrawl(ctx, 5, time.Hour)
	if err != nil {
		t.Fatalf("fourth claim: %v", err)
	}
	if len(fourth) != 0 {
		t.Fatalf("leased and future rows were claimed: %+v", fourth)
	}

	if err := s.MarkContactListCrawlFetched(ctx, first[0], "known-winner", 2, time.Hour); err != nil {
		t.Fatalf("mark fetched: %v", err)
	}
	var found bool
	var eligible time.Time
	if err := pool.QueryRow(ctx, `
		SELECT found_list, next_eligible_at FROM contact_list_crawl WHERE pubkey = 'hop-zero'
	`).Scan(&found, &eligible); err != nil {
		t.Fatalf("read mark: %v", err)
	}
	if !found || !eligible.After(time.Now().Add(30*time.Minute)) {
		t.Fatalf("found=%v eligible=%s", found, eligible)
	}

	if err := s.MarkContactListCrawlFailed(ctx, second[0], time.Minute, errors.New("relay down")); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	var lastError *string
	if err := pool.QueryRow(ctx, `SELECT last_error FROM contact_list_crawl WHERE pubkey = 'hop-one'`).Scan(&lastError); err != nil {
		t.Fatalf("read error: %v", err)
	}
	if lastError == nil || *lastError != "relay down" {
		t.Fatalf("last_error = %v", lastError)
	}
	if _, err := pool.Exec(ctx, `UPDATE contact_list_crawl SET next_eligible_at = now() WHERE pubkey = 'hop-one'`); err != nil {
		t.Fatal(err)
	}
	retry, err := s.ClaimContactListCrawl(ctx, 1, time.Hour)
	if err != nil || len(retry) != 1 || retry[0].Lane != "retry" {
		t.Fatalf("expected a retry lease: %v (%v)", retry, err)
	}
	if err := s.MarkContactListCrawlFailed(ctx, retry[0], time.Minute, errors.New("relay still down")); err != nil {
		t.Fatal(err)
	}
	var consecutive int
	if err := pool.QueryRow(ctx, `
		SELECT consecutive_failures, next_eligible_at FROM contact_list_crawl WHERE pubkey = 'hop-one'
	`).Scan(&consecutive, &eligible); err != nil || consecutive != 2 || !eligible.After(time.Now().Add(90*time.Second)) {
		t.Fatalf("expected longer retry after consecutive failure: failures=%d eligibility=%v (%v)", consecutive, eligible, err)
	}

}

func TestLatestKind10002Raw_UsesNewest(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	s := NewPostgresStore(pool)

	insertCrawlEvent(t, ctx, pool, "old-list", "author", 10002, `{"kind":10002,"tags":[["r","wss://old.example"]]}`)
	if _, err := pool.Exec(ctx, `UPDATE events SET created_at = 10 WHERE id = 'old-list'`); err != nil {
		t.Fatalf("age old list: %v", err)
	}
	insertCrawlEvent(t, ctx, pool, "new-list", "author", 10002, `{"kind":10002,"tags":[["r","wss://new.example","write"]]}`)
	if _, err := pool.Exec(ctx, `UPDATE events SET created_at = 20 WHERE id = 'new-list'`); err != nil {
		t.Fatalf("age new list: %v", err)
	}

	raw, err := s.LatestKind10002Raw(ctx, "author")
	if err != nil {
		t.Fatalf("load raw: %v", err)
	}
	if !strings.Contains(string(raw), "wss://new.example") || strings.Contains(string(raw), "wss://old.example") {
		t.Fatalf("raw = %s", raw)
	}
	missing, err := s.LatestKind10002Raw(ctx, "nobody")
	if err != nil || missing != nil {
		t.Fatalf("missing = %q, err = %v", missing, err)
	}
}

func insertProfileStats(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pubkey string, noteCount int, activity int64) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		INSERT INTO profile_public_stats (
			pubkey, follower_count, following_count, note_count, reply_count, recent_activity_at, derivation_version
		) VALUES ($1, 0, 0, $2, 0, $3, 1)
	`, pubkey, noteCount, activity); err != nil {
		t.Fatalf("insert profile stats %s: %v", pubkey, err)
	}
}

func insertCrawlEvent(t *testing.T, ctx context.Context, pool *pgxpool.Pool, id, pubkey string, kind int, raw string) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		VALUES ($1, $2, 1, $3, 'sig', '', $4::jsonb)
	`, id, pubkey, kind, raw); err != nil {
		t.Fatalf("insert event %s: %v", id, err)
	}
}

func crawlExists(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pubkey string) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM contact_list_crawl WHERE pubkey = $1)`, pubkey).Scan(&exists); err != nil {
		t.Fatalf("crawl exists %s: %v", pubkey, err)
	}
	return exists
}

func crawlHop(t *testing.T, ctx context.Context, pool *pgxpool.Pool, pubkey string) int {
	t.Helper()
	var hop int
	if err := pool.QueryRow(ctx, `SELECT hop FROM contact_list_crawl WHERE pubkey = $1`, pubkey).Scan(&hop); err != nil {
		t.Fatalf("crawl hop %s: %v", pubkey, err)
	}
	return hop
}

func TestCrawlFrontierResumesAtCapacityAndFencesOldLease(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	s := NewPostgresStore(pool)
	source := strings.Repeat("a", 64)
	first := strings.Repeat("b", 64)
	second := strings.Repeat("c", 64)

	insertCrawlEvent(t, ctx, pool, "winning-list", source, 3, "{}")
	if _, err := pool.Exec(ctx, `
		INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version)
		SELECT $1,3,'','winning-list',1,1;
	`, source); err != nil {
		t.Fatal(err)
	}
	for i, stmt := range []string{
		`INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
		  SELECT $1,'winning-list',1,jsonb_build_array($2::text,$3::text),1`,
		`INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		  VALUES($2,$1,'winning-list',1,1),($3,$1,'winning-list',1,1)`,
		`INSERT INTO contact_list_crawl(pubkey,hop,next_eligible_at)
		  VALUES ($1,0,now()-interval '1 minute'),($2,5,now()+interval '1 day')`,
	} {
		n := 3
		if i == 2 {
			n = 2
		}
		if _, err := pool.Exec(ctx, stmt, []any{source, first, second}[:n]...); err != nil {
			t.Fatal(err)
		}
	}

	claim, err := s.ClaimContactListCrawl(ctx, 1, time.Hour)
	if err != nil || len(claim) != 1 {
		t.Fatalf("claim=%v err=%v", claim, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE contact_list_crawl SET lease_until = now() - interval '1 minute' WHERE pubkey = $1`, source); err != nil {
		t.Fatal(err)
	}
	current, err := s.ClaimContactListCrawl(ctx, 1, time.Hour)
	if err != nil || len(current) != 1 || current[0].Token == claim[0].Token {
		t.Fatalf("current=%v err=%v", current, err)
	}
	err = s.MarkContactListCrawlFetched(ctx, claim[0], "obsolete", 2, time.Hour)
	if !errors.Is(err, ErrContactCrawlLeaseLost) {
		t.Fatalf("stale worker acknowledged: %v", err)
	}
	if err := s.MarkContactListCrawlFetched(ctx, current[0], "winning-list", 2, time.Hour); err != nil {
		t.Fatal(err)
	}
	if n, err := s.AdvanceContactListExpansion(ctx, 2, 2); err != nil || n != 0 {
		t.Fatalf("full queue advanced with %d new rows, err=%v", n, err)
	}
	if crawlExists(t, ctx, pool, second) || crawlHop(t, ctx, pool, first) != 1 {
		t.Fatal("duplicate did not get shorter hop or the full queue admitted an extra child")
	}
	var done bool
	if err := pool.QueryRow(ctx, `SELECT expansion_done FROM contact_list_crawl WHERE pubkey=$1`, source).Scan(&done); err != nil || done {
		t.Fatalf("full queue lost the deferred suffix: done=%t err=%v", done, err)
	}
	// An unrelated scoped miss must not erase a resumable local winner.
	if _, err := pool.Exec(ctx, `UPDATE contact_list_crawl SET next_eligible_at = now() WHERE pubkey = $1`, source); err != nil {
		t.Fatal(err)
	}
	miss, err := s.ClaimContactListCrawl(ctx, 1, time.Hour)
	if err != nil || len(miss) != 1 || miss[0].Pubkey != source {
		t.Fatalf("miss claim=%v error=%v", miss, err)
	}
	if err := s.MarkContactListCrawlFetched(ctx, miss[0], "", 2, time.Hour); err != nil {
		t.Fatal(err)
	}
	// The resident cap can stay fixed even when no old miss can be retired.
	if _, err := pool.Exec(ctx, `
		UPDATE contact_list_crawl SET found_list = TRUE, last_complete_at = now() - interval '2 days',
		    deferred_id = repeat('d',64), deferred_created_at = 2,
		    deferred_expires_at = extract(epoch FROM now() + interval '1 day')::bigint
		WHERE pubkey = $1
	`, first); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if _, err := s.AdvanceContactListExpansion(ctx, 2, 2); err != nil {
			t.Fatal(err)
		}
	}

	if !crawlExists(t, ctx, pool, first) || crawlExists(t, ctx, pool, second) {
		t.Fatal("expansion displaced an unexpired deferred candidate")
	}
	if _, err := pool.Exec(ctx, `
		UPDATE contact_list_crawl SET deferred_expires_at = extract(epoch FROM now())::bigint - 1
		WHERE pubkey = $1
	`, first); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if _, err := s.AdvanceContactListExpansion(ctx, 2, 2); err != nil {
			t.Fatal(err)
		}
	}
	var count, resident int
	if err := pool.QueryRow(ctx, `SELECT count(*), (SELECT resident_count FROM contact_list_crawl_cursor) FROM contact_list_crawl`).Scan(&count, &resident); err != nil || count != 2 || resident != count {
		t.Fatalf("resumed resident=%d actual=%d err=%v", resident, count, err)
	}
	if !crawlExists(t, ctx, pool, second) || crawlExists(t, ctx, pool, first) {
		t.Fatal("resumption did not exchange a cold completed resident for the deferred child")
	}
}

func TestCrawlLaneRotationServicesAllLanesWithOneSlot(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	s := NewPostgresStore(pool)
	if _, err := pool.Exec(ctx, `
		INSERT INTO contact_list_crawl(pubkey,hop,next_eligible_at,last_fetched_at,last_error)
		VALUES ('new',2,now()-interval '1 minute',NULL,NULL),
		       ('refresh',1,now()-interval '10 minutes',now()-interval '1 day',NULL),
		       ('retry',0,now()-interval '1 day',NULL,'earlier failure')
	`); err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"new", "refresh", "retry"} {
		claims, err := s.ClaimContactListCrawl(ctx, 1, time.Hour)
		if err != nil || len(claims) != 1 || claims[0].Pubkey != want {
			t.Fatalf("rotation %d wanted %s, got %v (%v)", i, want, claims, err)
		}
	}
}

func TestCrawlWinnerVerificationRemainsPendingAtHistoryCap(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	mustMigrateAndSeedDerivations(t, ctx, pool, "test-v1")
	s := NewPostgresStore(pool)
	source := strings.Repeat("a", 64)
	winnerID := strings.Repeat("0", 64)

	insertCrawlEvent(t, ctx, pool, winnerID, source, 3, "{}")
	if _, err := pool.Exec(ctx, `
		INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version)
		VALUES ($1,3,'',$2,1,1)
	`, source, winnerID); err != nil {
		t.Fatal(err)
	}
	if got, err := s.CheckContactListCrawl(ctx, source, winnerID); err != nil || got != "projection_pending" {
		t.Fatalf("missing projection = %q (%v)", got, err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
		VALUES ($1,$2,1,'[]'::jsonb,1)
	`, source, winnerID); err != nil {
		t.Fatal(err)
	}
	if got, err := s.CheckContactListCrawl(ctx, source, winnerID); err != nil || got != "current" {
		t.Fatalf("verified local winner = %q (%v)", got, err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO events(id, pubkey, created_at, kind, sig, content, raw_json)
		SELECT lpad(g::text,64,'0'), $1, 1, 3, 'sig', '', '{}'::jsonb
		FROM generate_series(1,65) AS g
	`, source); err != nil {
		t.Fatal(err)
	}
	if got, err := s.CheckContactListCrawl(ctx, source, winnerID); err != nil || got != "verification_over_budget" {
		t.Fatalf("truncated timestamp tie = %q (%v)", got, err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO contact_list_crawl(pubkey,hop,expansion_event_id,expansion_after,expansion_done,expansion_max_hops)
		VALUES ($1,0,$2,'prior-progress',FALSE,2)
	`, source, winnerID); err != nil {
		t.Fatal(err)
	}
	if admitted, err := s.AdvanceContactListExpansion(ctx, 2, 100); err != nil || admitted != 0 {
		t.Fatalf("unverified expansion admitted %d: %v", admitted, err)
	}
	var savedID, cursor string
	var done bool
	if err := pool.QueryRow(ctx, `
		SELECT expansion_event_id, expansion_after, expansion_done
		FROM contact_list_crawl WHERE pubkey=$1
	`, source).Scan(&savedID, &cursor, &done); err != nil || savedID != winnerID || cursor != "prior-progress" || done {
		t.Fatalf("checkpoint was reset: %q, %q, %t (%v)", savedID, cursor, done, err)
	}
}
