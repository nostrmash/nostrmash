package trust

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestInteractionComparisonAdmissionAndRefresh(t *testing.T) {
	ctx := context.Background()
	pool := setupTrustRuntimePool(t, ctx)
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	seedFollowerEdge(t, ctx, pool, "follow-a", "alice", "bob")
	seedFollowerEdge(t, ctx, pool, "follow-b", "bob", "alice")
	exec(`
		INSERT INTO trust_interaction_edge_weights (src_pubkey,dst_pubkey,weight)
		VALUES ('charlie','bob',9)
	`)
	exec(`
		INSERT INTO events (id,pubkey,kind,created_at,sig,content,raw_json)
		VALUES ('note-a','alice',1,0,'','','{}'), ('reaction-b','bob',7,0,'','','{}')
	`)
	exec(`
		INSERT INTO reaction_events (event_id,target_event_id,reactor_pubkey,content,created_at,derivation_version)
		VALUES ('reaction-b','note-a','bob','+',0,1)
	`)
	readWeight := func(src, dst string) float64 {
		t.Helper()
		var weight float64
		if err := pool.QueryRow(ctx, "SELECT weight FROM trust_interaction_edge_weights WHERE src_pubkey=$1 AND dst_pubkey=$2", src, dst).Scan(&weight); err != nil {
			t.Fatal(err)
		}
		return weight
	}

	got, err := CompareFollowAndInteractionRanks(ctx, pool, 2, false)
	if err != nil || got.NodeCount != 2 || got.InteractionEdgeCount != 1 || got.TopN != 2 || len(got.FollowInteractionTop) != 2 {
		t.Fatalf("read-only comparison: %+v, %v", got, err)
	}
	if readWeight("charlie", "bob") != 9 {
		t.Fatal("read-only comparison changed the old weights")
	}
	got, err = CompareFollowAndInteractionRanks(ctx, pool, 2, true)
	if err != nil || got.InteractionEdgeCount != 1 || len(got.FollowOnlyTop) != 2 {
		t.Fatalf("refresh comparison: %+v, %v", got, err)
	}
	if readWeight("bob", "alice") != 1 {
		t.Fatal("admitted refresh did not write the replacement projection")
	}

	// Any attempted delete after this point would fail before producing a
	// comparison error. Reject oversized and busy requests without running DML.
	exec(`
		CREATE FUNCTION reject_rank_probe_write() RETURNS trigger LANGUAGE plpgsql
		AS 'BEGIN RAISE EXCEPTION ''interaction probe unexpectedly wrote''; END';
		CREATE TRIGGER reject_rank_probe_write BEFORE DELETE ON trust_interaction_edge_weights
		FOR EACH STATEMENT EXECUTE FUNCTION reject_rank_probe_write()
	`)
	t.Run("concurrent request", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", interactionComparisonLock); err != nil {
			t.Fatal(err)
		}
		if _, err := CompareFollowAndInteractionRanks(ctx, pool, 2, true); !errors.Is(err, ErrInteractionComparisonBusy) {
			t.Fatalf("blocked refresh error = %v", err)
		}
	})
	t.Run("follow graph budget boundary", func(t *testing.T) {
		exec(`
			INSERT INTO follower_edges (followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
			SELECT 'target-' || i, 'alice', 'follow-a', 0, 1 FROM generate_series(1,$1::integer) i
		`, interactionComparisonRows-3)
		started := time.Now()
		if got, err := CompareFollowAndInteractionRanks(ctx, pool, 2, false); err != nil || got.NodeCount != interactionComparisonRows-1 {
			t.Fatalf("comparison at exact budget: %+v, %v", got, err)
		}
		t.Logf("%d combined rows within budget in %s", interactionComparisonRows, time.Since(started))
		exec(`
			INSERT INTO follower_edges (followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
			VALUES ('target-over-a','alice','follow-a',0,1),
			       ('target-over-b','alice','follow-a',0,1),
			       ('target-over-c','alice','follow-a',0,1)
		`)
		for _, refresh := range []bool{false, true} {
			if _, err := CompareFollowAndInteractionRanks(ctx, pool, 2, refresh); !errors.Is(err, ErrInteractionComparisonBudget) {
				t.Fatalf("refresh=%v, oversized graph error = %v", refresh, err)
			}
		}
		exec("DELETE FROM follower_edges WHERE followed_pubkey LIKE 'target-%'")
	})
	t.Run("oversized raw inputs without usable interactions", func(t *testing.T) {
		exec(`
			INSERT INTO events (id,pubkey,kind,created_at,sig,content,raw_json)
			SELECT 'unresolved-reaction-' || i, 'bob', 7, 0, '', '', '{}' FROM generate_series(1,$1::integer) i
		`, interactionComparisonRows)
		exec(`
			INSERT INTO reaction_events (event_id,target_event_id,reactor_pubkey,content,created_at,derivation_version)
			SELECT id, 'missing-target', 'bob', '+', 0, 1 FROM events WHERE id LIKE 'unresolved-reaction-%'
		`)
		if _, err := CompareFollowAndInteractionRanks(ctx, pool, 2, true); !errors.Is(err, ErrInteractionComparisonBudget) {
			t.Fatalf("oversized raw input error = %v", err)
		}
		if _, err := CompareFollowAndInteractionRanks(ctx, pool, 2, false); err != nil {
			t.Fatalf("read-only comparison should ignore raw inputs: %v", err)
		}
	})
	t.Run("oversized previous weight projection", func(t *testing.T) {
		exec(`
			INSERT INTO trust_interaction_edge_weights (src_pubkey,dst_pubkey,weight)
			SELECT 'alice', 'weight-' || i, 1 FROM generate_series(1,$1::integer) i
		`, interactionComparisonRows)
		for _, refresh := range []bool{false, true} {
			if _, err := CompareFollowAndInteractionRanks(ctx, pool, 2, refresh); !errors.Is(err, ErrInteractionComparisonBudget) {
				t.Fatalf("refresh=%v, oversized weight error = %v", refresh, err)
			}
		}
	})
}
