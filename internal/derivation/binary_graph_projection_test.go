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

func TestBinaryGraphMirrorsSignedWinnerAndSeed(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "graph-shadow")
	h := derivation.NewHandlers(pool)
	s := store.NewPostgresStore(pool)
	now := time.Now().UTC().Truncate(time.Second)
	key, _ := btcec.PrivKeyFromBytes([]byte{27})
	signer := hex.EncodeToString(schnorr.SerializePubKey(key.PubKey()))

	project := func(at time.Time, tags [][]string) model.Event {
		t.Helper()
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
			t.Fatalf("signed graph fixture: %v", result.Err)
		}
		e := model.Event{ID: id, Sig: sig, Pubkey: signer, CreatedAt: at.Unix(), Kind: 3, RawJSON: raw, FirstSeenAt: now, InsertedAt: now}
		if err := s.InsertCanonicalEvent(ctx, e, tags, "wss://graph.fixture", now); err != nil {
			t.Fatal(err)
		}
		if err := h.UpdateReplaceableState(ctx, e.ID); err != nil {
			t.Fatal(err)
		}
		if err := h.ProjectContactListsLatest(ctx, e.ID); err != nil {
			t.Fatal(err)
		}
		return e
	}
	// Each tag is 73-ish bytes. Stay inside the normal signed payload
	// limit while driving a large atomic replacement.
	tags := make([][]string, 3400)
	for i := range tags {
		tags[i] = []string{"p", fmt.Sprintf("%064x", i+1000)}
	}
	first := project(now.Add(-2*time.Minute), tags)
	if _, err := pool.Exec(ctx, "INSERT INTO binary_graph_control(mirror_enabled) VALUES(true)"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		var count int
		if err := pool.QueryRow(ctx, "SELECT graph_seed_signer($1)", signer).Scan(&count); err != nil || count != len(tags) {
			t.Fatalf("idempotent seed count=%d err=%v", count, err)
		}
	}
	replacement := project(now.Add(-time.Minute), tags[1:])
	empty := project(now, [][]string{})
	for _, e := range []model.Event{first, replacement, empty} {
		var exists bool
		if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM graph_source_proofs WHERE event_id=$1)", e.ID).Scan(&exists); err != nil || !exists {
			t.Fatalf("signed proof %s not found: %v", e.ID, err)
		}
	}
	if err := h.ProjectContactListsLatest(ctx, first.ID); err != nil {
		t.Fatal(err)
	}
	var wide, binary int
	if err := pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM follower_edges),(SELECT count(*) FROM follower_edges_binary)").Scan(&wide, &binary); err != nil || wide != 0 || binary != 0 {
		t.Fatalf("empty winner or stale replay drift: %d / %d (%v)", wide, binary, err)
	}
}
