package derivation_test

import (
	"context"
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
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestDurableIntegratedGraphReplacementCost(t *testing.T) {
	// This fixture runs alone against the disposable service. It measures
	// dual-write cost through the real application during coexistence.
	ctx := t.Context()
	key, _ := btcec.PrivKeyFromBytes([]byte{121})
	beginAt := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
	type receipt struct {
		event model.Event
		tags  [][]string
	}
	const edgeCount = 640
	input := make([]receipt, 9)
	for pass := range input {
		tags := make([][]string, edgeCount)
		for index := range tags {
			// A fixed core plus a quarter-list replacement on each pass.
			target := index + 1000
			if index < edgeCount/4 {
				target += pass * edgeCount
			}
			tags[index] = []string{"p", fmt.Sprintf("%064x", target)}
		}
		at := beginAt.Add(time.Duration(pass) * time.Second)
		input[pass] = receipt{signedDurableGraphEvent(t, key, at, tags), tags}
	}
	for pair := 0; pair < 5; pair++ {
		for arm := 0; arm < 2; arm++ {
			mirror := (pair+arm)%2 == 1
			t.Run(fmt.Sprintf("pair-%d-mirror-%t", pair, mirror), func(t *testing.T) {
				pool := setupSchemaPool(t, t.Context(), testDatabaseURL(t))
				derivationbootstrap.MustMigrate(t, t.Context(), pool, "durable-integrated-write")
				if _, err := pool.Exec(ctx, "INSERT INTO binary_graph_control(mirror_enabled) VALUES($1)", mirror); err != nil {
					t.Fatal(err)
				}
				h := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{
					IncrementalProfilePublicStats:    boolPtr(true),
					IncrementalProfileDiscoveryStats: boolPtr(true),
					IncrementalAuthorActivityDaily:   boolPtr(true),
				})
				s := store.NewPostgresStore(pool)
				project := func(r receipt) {
					t.Helper()
					if err := s.InsertCanonicalEvent(ctx, r.event, r.tags, "wss://graph-test.example", r.event.FirstSeenAt); err != nil {
						t.Fatal(err)
					}
					if err := h.UpdateReplaceableState(ctx, r.event.ID); err != nil {
						t.Fatal(err)
					}
					if err := h.ProjectContactListsLatest(ctx, r.event.ID); err != nil {
						t.Fatal(err)
					}
				}
				project(input[0])
				if _, err := pool.Exec(ctx, "CHECKPOINT"); err != nil {
					t.Fatal(err)
				}
				var startLSN string
				if err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&startLSN); err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				for _, r := range input[1:] {
					project(r)
				}
				elapsed := time.Since(start)
				var wal, wideBytes, binaryBytes int64
				var wide, binary int
				err := pool.QueryRow(ctx, `
					SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint,
					       pg_total_relation_size('follower_edges'),
					       pg_total_relation_size('follower_edges_binary')+pg_total_relation_size('graph_source_proofs'),
					       (SELECT count(*) FROM follower_edges),(SELECT count(*) FROM follower_edges_binary)
				`, startLSN).Scan(&wal, &wideBytes, &binaryBytes, &wide, &binary)
				if err != nil || wide != edgeCount || (mirror && binary != wide) || (!mirror && binary != 0) {
					t.Fatalf("mirror %t graph count %d/%d err=%v", mirror, wide, binary, err)
				}
				t.Logf("real write coexistence pair=%d mirror=%t passes=%d elapsed=%v generated_wal=%d legacy_bytes=%d shadow_bytes_including_proof=%d", pair, mirror, len(input)-1, elapsed, wal, wideBytes, binaryBytes)
			})
		}
	}
}

func signedDurableGraphEvent(t *testing.T, key *btcec.PrivateKey, at time.Time, tags [][]string) model.Event {
	t.Helper()
	signer := hex.EncodeToString(schnorr.SerializePubKey(key.PubKey()))
	unsigned, err := json.Marshal([]any{0, signer, at.Unix(), 3, tags, ""})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(unsigned)
	signature, err := schnorr.Sign(key, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	id, sig := hex.EncodeToString(digest[:]), hex.EncodeToString(signature.Serialize())
	raw, err := json.Marshal(map[string]any{"id": id, "sig": sig, "pubkey": signer, "created_at": at.Unix(), "kind": 3, "content": "", "tags": tags})
	if err != nil {
		t.Fatal(err)
	}
	if result := nostr.ParseAndValidate(raw, nostr.Options{}); !result.Valid() {
		t.Fatal(result.Err)
	}
	return model.Event{ID: id, Sig: sig, Pubkey: signer, CreatedAt: at.Unix(), Kind: 3, RawJSON: raw, FirstSeenAt: at, InsertedAt: at}
}

func TestDurableGraphRepairAfterInterruptedCopy(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "durable-interrupted-copy")
	s, h := store.NewPostgresStore(pool), derivation.NewHandlers(pool)
	key, _ := btcec.PrivKeyFromBytes([]byte{123})
	now := time.Now().UTC().Truncate(time.Second)
	record := func(at time.Time, target int) model.Event {
		t.Helper()
		tags := [][]string{{"p", fmt.Sprintf("%064x", target)}}
		ev := signedDurableGraphEvent(t, key, at, tags)
		if err := s.InsertCanonicalEvent(ctx, ev, tags, "wss://graph-test.example", now); err != nil {
			t.Fatal(err)
		}
		if err := h.UpdateReplaceableState(ctx, ev.ID); err != nil {
			t.Fatal(err)
		}
		return ev
	}
	first := record(now.Add(-2*time.Minute), 10001)
	if err := h.ProjectContactListsLatest(ctx, first.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO binary_graph_control(mirror_enabled) VALUES(true)"); err != nil {
		t.Fatal(err)
	}
	seed := func(ctx context.Context) error {
		var count int
		err := pool.QueryRow(ctx, "SELECT graph_seed_signer($1)", first.Pubkey).Scan(&count)
		if err == nil && count != 1 {
			return fmt.Errorf("seeded %d edges, want one", count)
		}
		return err
	}
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(ctx) }()
	if _, err := lock.Exec(ctx, "SELECT relay_intel_lock_coordinate($1,3,'')", first.Pubkey); err != nil {
		t.Fatal(err)
	}
	interrupted, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = interrupted.Rollback(ctx) }()
	if _, err := interrupted.Exec(ctx, "SET LOCAL lock_timeout='150ms'"); err != nil {
		t.Fatal(err)
	}
	_, err = interrupted.Exec(ctx, "SELECT graph_seed_signer($1)", first.Pubkey)
	var timeout *pgconn.PgError
	if !errors.As(err, &timeout) || timeout.Code != "55P03" {
		t.Fatalf("interrupted copy returned %v", err)
	}
	if err := interrupted.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var before int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM follower_edges_binary").Scan(&before); err != nil || before != 0 {
		t.Fatalf("partial graph copy found %d binary edges, err=%v", before, err)
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	second := record(now.Add(-time.Minute), 10002)
	resume := make(chan error, 2)
	go func() { resume <- seed(ctx) }()
	go func() { resume <- h.ProjectContactListsLatest(ctx, second.ID) }()
	if firstErr, secondErr := <-resume, <-resume; firstErr != nil || secondErr != nil {
		t.Fatalf("concurrent recovery returned %v and %v", firstErr, secondErr)
	}
	assertEdges := func(legacy, binary string) {
		t.Helper()
		var wideSource, shadowSource string
		err := pool.QueryRow(ctx, `
			SELECT (SELECT source_event_id FROM follower_edges),
			       (SELECT p.event_id FROM follower_edges_binary b JOIN graph_source_proofs p USING(source))
		`).Scan(&wideSource, &shadowSource)
		if err != nil || wideSource != legacy || shadowSource != binary {
			t.Fatalf("wrong signed authorities after copy or rollback, err=%v", err)
		}
	}
	assertEdges(second.ID, second.ID)
	if _, err := pool.Exec(ctx, "UPDATE binary_graph_control SET mirror_enabled=false"); err != nil {
		t.Fatal(err)
	}
	third := record(now, 10003)
	if err := h.ProjectContactListsLatest(ctx, third.ID); err != nil {
		t.Fatal(err)
	}
	assertEdges(third.ID, second.ID)
	if _, err := pool.Exec(ctx, "UPDATE binary_graph_control SET mirror_enabled=true"); err != nil {
		t.Fatal(err)
	}
	if err := seed(ctx); err != nil {
		t.Fatal(err)
	}
	assertEdges(third.ID, third.ID)
}
