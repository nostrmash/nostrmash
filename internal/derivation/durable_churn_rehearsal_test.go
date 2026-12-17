package derivation_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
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
	signer := hex.EncodeToString(schnorr.SerializePubKey(key.PubKey()))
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
		input[pass] = receipt{model.Event{ID: id, Sig: sig, Pubkey: signer, CreatedAt: at.Unix(), Kind: 3, RawJSON: raw, FirstSeenAt: at, InsertedAt: at}, tags}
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
