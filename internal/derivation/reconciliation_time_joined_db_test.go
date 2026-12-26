package derivation_test

import (
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestReconciliationTimeJoinedAfterReplaceablePurge(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test")
	// This archived-source case is independent of the current discovery
	// window. The separate pinned-window fixture covers hourly comparisons.
	h := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{
		IncrementalProfileDiscoveryStats: boolPtr(false),
	})
	s := store.NewPostgresStore(pool)
	asOf := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	key, _ := btcec.PrivKeyFromBytes([]byte("disposable time joined fixture"))
	old := signedHistoryEvent(t, key, 0, asOf.AddDate(0, -2, 0), asOf.AddDate(0, -2, 0), `{"name":"old"}`)
	current := signedHistoryEvent(t, key, 0, asOf.AddDate(0, -2, 1), asOf.AddDate(0, -2, 1), `{"name":"current"}`)
	if err := insertEvents(t, ctx, s, old, current); err != nil {
		t.Fatal(err)
	}
	for _, eventID := range []string{old.ID, current.ID} {
		if err := h.DeriveEventBundle(ctx, eventID); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, "UPDATE jobs SET status='succeeded' WHERE job_type='derive_event_bundle'"); err != nil {
		t.Fatal(err)
	}
	if deleted, err := s.PurgeSupersededReplaceableEvents(ctx, asOf.AddDate(0, 0, -1), asOf.AddDate(0, 0, -7), 2); err != nil || deleted != 1 {
		t.Fatalf("superseded purge removed=%d, err=%v", deleted, err)
	}

	report, err := h.ReconcileIncrementalAuthorStatsSample(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Mismatches) != 1 {
		t.Fatalf("expected one isolated profile mismatch, got %+v", report)
	}
	m := report.Mismatches[0]
	if m.Pubkey != old.Pubkey || m.Field != "time_joined" || m.Incremental != old.CreatedAt || m.Recomputed != current.CreatedAt {
		t.Fatalf("unexpected retained-source divergence: %+v", m)
	}
	for i := 0; i < 2; i++ {
		heals := h.HealReconciliationMismatches(ctx, report.Mismatches)
		if len(heals) != 1 || heals[0].Action != "profile_time_joined" || heals[0].Err != nil {
			t.Fatalf("expected bounded time_joined repair: %+v", heals)
		}
	}
	report, err = h.ReconcileIncrementalAuthorStatsSample(ctx, 1)
	if err != nil || len(report.Mismatches) != 0 {
		t.Fatalf("after two repairs: %+v, %v", report, err)
	}
}
