package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestCreatorCaptureCustodySharesExpiryFence(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator lifecycle custody"), "lifecycle_trial")
	derivationbootstrap.MustMigrate(t, ctx, pool, "creator lifecycle custody")
	resolve := func(generation int) lifecycle.Effective {
		t.Helper()
		policy, err := config.ResolveLifecyclePolicy([]byte(fmt.Sprintf(`{"version":1,"generation":%d,"preset":"balanced","capacity":{"postgres_bytes":12000000000,"search_bytes":5000000000,"free_reserve_bytes":1000000000}}`, generation)))
		if err != nil {
			t.Fatal(err)
		}
		return policy
	}
	state, err := store.ProposeLifecyclePolicy(ctx, pool, resolve(1), store.LifecycleProposalRef{})
	if err != nil {
		t.Fatal(err)
	}
	trial, err := store.NewPostgresStore(pool).InstallProposedLifecycleRehearsal(ctx, nil, state.Proposed.LifecycleProposalRef)
	if err != nil {
		t.Fatal(err)
	}
	h, err := (Handlers{pool: pool}).WithCreatorEvidenceRehearsal(trial)
	if err != nil {
		t.Fatal(err)
	}
	born := time.Now().UTC().Truncate(time.Second).AddDate(0, 0, -100)
	cut := born.AddDate(0, 0, 8)
	floor := cut.AddDate(0, 0, -32).Unix()
	key, pub := btcec.PrivKeyFromBytes([]byte("disposable creator custody key"))
	event := relationshipSignedFixture{Kind: 1, CreatedAt: born.Unix(), Content: "creator custody fixture",
		Pubkey: hex.EncodeToString(schnorr.SerializePubKey(pub)), Tags: [][]string{}}
	canonical, err := json.Marshal([]any{0, event.Pubkey, event.CreatedAt, event.Kind, event.Tags, event.Content})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(canonical)
	signature, err := schnorr.Sign(key, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	event.ID, event.Sig = hex.EncodeToString(digest[:]), hex.EncodeToString(signature.Serialize())
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := trial.Ingest(ctx, store.LifecycleIntake{Path: lifecycle.Background,
		RelayURL: "wss://fixture.example", Payload: raw, SeenAt: born})
	if err != nil || !saved.Inserted {
		t.Fatalf("signed creator source failed intake: %+v %v", saved, err)
	}
	expiry, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = expiry.Rollback(ctx) }()
	if _, err := expiry.Exec(ctx, "SELECT 1 FROM lifecycle_rehearsal_policy WHERE singleton FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	var pgErr *pgconn.PgError
	if _, err := h.creatorPostAge(ctx, event.Pubkey, event.ID, cut, floor, 0, 1); !errors.As(err, &pgErr) || pgErr.Code != "55P03" {
		t.Fatalf("capture did not wait for the expiry fence: %v", err)
	}
	if err := expiry.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	curve, err := h.creatorPostAge(ctx, event.Pubkey, event.ID, cut, floor, 0, 1)
	if err != nil || curve.Captured != 1 {
		t.Fatalf("capture failed after expiry released its lock: %+v %v", curve, err)
	}
	milestones, err := h.creatorMilestones(ctx, event.Pubkey, event.ID, cut, floor, 0, 1)
	if err != nil || len(milestones) != 3 {
		t.Fatalf("milestone capture failed: %+v %v", milestones, err)
	}
	var until int64
	if err := pool.QueryRow(ctx, "SELECT replay_until FROM creator_age_replay_targets WHERE event_id=$1", event.ID).Scan(&until); err != nil ||
		until != born.AddDate(0, 0, 120).Unix() {
		t.Fatalf("capture changed the shared correction clock: %d %v", until, err)
	}
	if _, err := store.ProposeLifecyclePolicy(ctx, pool, resolve(2), state.Proposed.LifecycleProposalRef); err != nil {
		t.Fatal(err)
	}
	if _, err := h.creatorPostAge(ctx, event.Pubkey, event.ID, cut.Add(time.Hour), floor, 0, 1); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("post-age writer accepted stale generation: %v", err)
	}
	if _, err := h.creatorMilestones(ctx, event.Pubkey, event.ID, cut.Add(time.Hour), floor, 0, 1); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("milestone writer accepted stale generation: %v", err)
	}
}
