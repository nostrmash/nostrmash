package derivation

import (
	"context"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestMeilisearchAbandonedClaimCanBeReplaced(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "meilisearch claim"), "claim")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pending_meilisearch_syncs(event_id,kind) VALUES ('note',1)`); err != nil {
		t.Fatal(err)
	}
	worker := &Handlers{pool: pool}
	replacement := &Handlers{pool: pool}
	take := func(h *Handlers, want int) meiliClaim {
		t.Helper()
		c, err := h.claimPendingMeilisearchSyncs(ctx, 1, meiliClaimNotes)
		if err != nil || c.picked != want {
			t.Fatalf("claim = %+v, %v; want %d", c, err, want)
		}
		return c
	}
	first := take(worker, 1)
	take(replacement, 0)
	if _, err := pool.Exec(ctx, `UPDATE pending_meilisearch_syncs SET claim_until=now()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	second := take(replacement, 1)
	if first.tokens[0] == second.tokens[0] {
		t.Fatal("replacement reused abandoned token")
	}
	if err := worker.finishMeilisearchClaim(ctx, first, first.tokens, false); err != nil {
		t.Fatal(err)
	}
	var token string
	if err := pool.QueryRow(ctx, `SELECT claim_token FROM pending_meilisearch_syncs WHERE event_id='note'`).Scan(&token); err != nil || token != second.tokens[0] {
		t.Fatalf("replacement's lease after stale acknowledgement = %q, %v", token, err)
	}
	if err := replacement.finishMeilisearchClaim(ctx, second, second.tokens, false); err != nil {
		t.Fatal(err)
	}
	take(worker, 0)
	var remaining int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pending_meilisearch_syncs`).Scan(&remaining); err != nil || remaining != 0 {
		t.Fatalf("remaining = %d, %v", remaining, err)
	}
}
