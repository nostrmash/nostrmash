package meili

import (
	"context"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestPrunePendingMeilisearchSyncs_DeletesOnlyRowsAtOrBeforeCutoff(t *testing.T) {
	ctx := context.Background()
	dbURL := dbtest.DatabaseURL(t, "meili_prune")
	pool := dbtest.SetupSchemaPool(t, ctx, dbURL, "meili_prune")
	if err := store.Migrate(ctx, pool, "meili-prune-test"); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	if _, err := pool.Exec(ctx, `
		INSERT INTO pending_meilisearch_syncs (event_id, marked_at, kind) VALUES
			('old_a', now() - interval '2 hours', 0),
			('old_b', now() - interval '1 hour', 0),
			('boundary', now(), 1),
			('new_a', now() + interval '1 hour', 1),
            ('leased', now() - interval '1 hour', 1)
	`); err != nil {
		t.Fatalf("seed pending rows: %v", err)
	}

	if _, err := pool.Exec(ctx, `UPDATE pending_meilisearch_syncs SET claim_token='active', claim_until=now()+interval '1 minute' WHERE event_id='leased'`); err != nil {
		t.Fatal(err)
	}
	var syncStartedAt time.Time
	if err := pool.QueryRow(ctx, `
		SELECT marked_at FROM pending_meilisearch_syncs WHERE event_id = 'boundary'
	`).Scan(&syncStartedAt); err != nil {
		t.Fatalf("load boundary marked_at: %v", err)
	}

	deleted, err := prunePendingMeilisearchSyncs(ctx, pool, syncStartedAt)
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if deleted != 3 {
		t.Fatalf("deleted=%d, want 3 (old_a, old_b, boundary)", deleted)
	}

	var survivors []string
	if err := pool.QueryRow(ctx, `SELECT array_agg(event_id ORDER BY event_id) FROM pending_meilisearch_syncs`).Scan(&survivors); err != nil {
		t.Fatal(err)
	}
	if len(survivors) != 2 || survivors[0] != "leased" || survivors[1] != "new_a" {
		t.Fatalf("survivors = %v", survivors)
	}
}
