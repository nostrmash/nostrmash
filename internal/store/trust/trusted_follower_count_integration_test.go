package trust_test

import (
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/store/trust"
)

func TestTrustedFollowerRecountDoesNotFabricateMissingHeaders(t *testing.T) {
	ctx, pool, _ := setupTrustStore(t)
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		VALUES ('test-list', 'recount-source', 100, 3, '', '', '{}');
		INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id,
			contact_list_created_at, derivation_version)
		VALUES ('recount-missing', 'recount-source', 'test-list', 100, 1),
		       ('recount-ready', 'recount-source', 'test-list', 100, 1);
		INSERT INTO profile_public_stats (pubkey, follower_count, trusted_follower_count, derivation_version)
		VALUES ('recount-ready', 1, 0, 1);
		INSERT INTO trust_pubkeys_latest (pubkey, min_hops) VALUES ('recount-source', 1);
	`); err != nil {
		t.Fatal(err)
	}
	if err := trust.RecountTrustedFollowerCounts(ctx, pool, trust.TrustedFollowerPolicy{MaxHops: 3}); err != nil {
		t.Fatal(err)
	}
	var readyCount int
	var pending, fabricated bool
	err := pool.QueryRow(ctx, `
		SELECT
			(SELECT trusted_follower_count FROM profile_public_stats WHERE pubkey = 'recount-ready'),
			COALESCE((SELECT requires_public_stats FROM pending_profile_stats_recomputes WHERE pubkey = 'recount-missing'), false),
			EXISTS (SELECT 1 FROM profile_public_stats WHERE pubkey = 'recount-missing')
	`).Scan(&readyCount, &pending, &fabricated)
	if err != nil || readyCount != 1 || !pending || fabricated {
		t.Fatalf("ready = %d, missing pending = %t, fabricated = %t, err = %v", readyCount, pending, fabricated, err)
	}

	// An existing unclaimed forced repair already requests an absolute
	// recount. Once claimed, it must be re-marked for the token's CAS.
	var original, stamp time.Time
	const markedAt = `SELECT marked_at FROM pending_profile_stats_recomputes WHERE pubkey='recount-missing'`
	if err := pool.QueryRow(ctx, markedAt).Scan(&original); err != nil {
		t.Fatal(err)
	}
	if err := trust.RecountTrustedFollowerCounts(ctx, pool, trust.TrustedFollowerPolicy{MaxHops: 3}); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, markedAt).Scan(&stamp); err != nil || !stamp.Equal(original) {
		t.Fatalf("unclaimed forced repair was rewritten: %s vs %s, %v", stamp, original, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE pending_profile_stats_recomputes
		SET claim_token=gen_random_uuid(), claimed_at=now() WHERE pubkey='recount-missing'`); err != nil {
		t.Fatal(err)
	}
	if err := trust.RecountTrustedFollowerCounts(ctx, pool, trust.TrustedFollowerPolicy{MaxHops: 3}); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, markedAt).Scan(&stamp); err != nil || !stamp.After(original) {
		t.Fatalf("claimed forced repair lost its new mark: %s vs %s, %v", stamp, original, err)
	}

	// Hold an existing counter-row write while the recount takes its
	// staged snapshot. The staged graph sees one follower. When the live
	// writer commits, the frozen value is obsolete and may not be applied.
	if _, err := pool.Exec(ctx, `UPDATE profile_public_stats SET trusted_follower_count = 0 WHERE pubkey = 'recount-ready'`); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var backend int
	if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&backend); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE profile_public_stats SET follower_count = 0 WHERE pubkey = 'recount-ready'`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM follower_edges WHERE followed_pubkey = 'recount-ready'`); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- trust.RecountTrustedFollowerCounts(ctx, pool, trust.TrustedFollowerPolicy{MaxHops: 3}) }()
	timeout := time.Now().Add(5 * time.Second)
	for {
		var waits bool
		if err := pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity a
			               WHERE a.wait_event_type = 'Lock' AND $1 = ANY(pg_blocking_pids(a.pid)))
		`, backend).Scan(&waits); err != nil {
			t.Fatal(err)
		}
		if waits {
			break
		}
		if time.Now().After(timeout) {
			t.Fatal("recount did not wait for the in-flight write")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var observed, trusted int
	if err := pool.QueryRow(ctx, `
		SELECT follower_count, trusted_follower_count
		FROM profile_public_stats WHERE pubkey = 'recount-ready'
	`).Scan(&observed, &trusted); err != nil || observed != 0 || trusted != 0 {
		t.Fatalf("in-flight update was overwritten: observed=%d trusted=%d err=%v", observed, trusted, err)
	}
}
