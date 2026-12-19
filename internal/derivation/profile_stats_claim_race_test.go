package derivation

import (
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestProfileStatsContentionAfterClaimPreservesPromotedRepair(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "profile claim race"), "profile_claim_race")
	if err := dbmigrate.Migrate(ctx, pool, "profile-claim-race"); err != nil {
		t.Fatal(err)
	}
	if err := EnsureRegisteredDerivations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		-- Advisory locks span the database, including the other test
		-- schemas used concurrently by the race suite. Keep this fixture's
		-- stripe outside the production range while exercising the same
		-- conflict between its writer and its sweeper.
		CREATE OR REPLACE FUNCTION profile_follower_lock_stripe(p_pubkey text)
		RETURNS integer LANGUAGE sql IMMUTABLE STRICT AS $$
		    SELECT 1024 + (hashtext(p_pubkey) & 1023)
		$$;
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES
		    ('test-note', 'oldest', extract(epoch from now())::bigint, 1, 'sig', 'note', '{"tags":[]}');
		INSERT INTO pending_profile_stats_recomputes (pubkey, marked_at) VALUES
		    ('oldest', clock_timestamp() - interval '20 seconds'), ('next', clock_timestamp());
	`); err != nil {
		t.Fatal(err)
	}
	h := NewHandlers(pool)
	take := func(want string, deferred []string) pendingProfileStatsClaim {
		t.Helper()
		claim, ok, err := h.claimPendingProfileStatsPubkey(ctx, deferred)
		if err != nil || !ok || claim.pubkey != want {
			t.Fatalf("claim pubkey=%q picked=%t wanted=%q error=%v", claim.pubkey, ok, want, err)
		}
		return claim
	}
	original := take("oldest", nil)
	promote, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = promote.Rollback(ctx) }()
	if err := markFollowerStatsForRepair(ctx, promote, []string{original.pubkey}); err != nil {
		t.Fatal(err)
	}
	if err := promote.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// A contact-list writer can take this stripe after the claim commits.
	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if err := lockFollowerStatsTargets(ctx, writer, []string{original.pubkey}); err != nil {
		t.Fatal(err)
	}
	retry, err := h.processPendingProfileStatsClaim(ctx, original)
	if err != nil || !retry {
		t.Fatalf("known post-claim contention must defer: retry=%t error=%v", retry, err)
	}
	var marked time.Time
	var repair, claimed bool
	if err := pool.QueryRow(ctx, `
		SELECT marked_at, requires_public_stats, claim_token IS NOT NULL
		FROM pending_profile_stats_recomputes WHERE pubkey=$1
	`, original.pubkey).Scan(&marked, &repair, &claimed); err != nil {
		t.Fatal(err)
	}
	if !marked.After(original.markedAt) || !repair || claimed {
		t.Fatalf("promoted mark lost or left on a lease: marked=%s repair=%t claimed=%t", marked, repair, claimed)
	}
	if err := writer.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	next := take("next", []string{original.pubkey})
	if retry, err := h.processPendingProfileStatsClaim(ctx, next); err != nil || retry {
		t.Fatalf("next pubkey did not drain: retry=%t error=%v", retry, err)
	}
	replacement := take("oldest", nil)
	if replacement.token == original.token || !replacement.markedAt.Equal(marked) {
		t.Fatal("retry did not take the promoted generation with a new token")
	}
	if err := h.releasePendingProfileStatsClaim(ctx, original.pubkey, original.token); err != nil {
		t.Fatal(err)
	}
	var activeToken string
	if err := pool.QueryRow(ctx, "SELECT claim_token FROM pending_profile_stats_recomputes WHERE pubkey=$1",
		replacement.pubkey).Scan(&activeToken); err != nil || activeToken != replacement.token {
		t.Fatalf("stale release disturbed the replacement's claim: token=%s error=%v", activeToken, err)
	}
	if retry, err := h.processPendingProfileStatsClaim(ctx, replacement); err != nil || retry {
		t.Fatalf("promoted repair did not complete: retry=%t error=%v", retry, err)
	}
	var pending int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM pending_profile_stats_recomputes").Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("queue should drain: pending=%d error=%v", pending, err)
	}
}
