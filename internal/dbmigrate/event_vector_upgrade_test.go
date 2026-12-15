package dbmigrate_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestEventVectorUpgradePreservesSignedEventsAndSearch(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "event vector upgrade"), "event_vector_upgrade")
	before := func(name string) bool { return name < "000175_" }
	if err := dbmigrate.MigrateMatching(ctx, pool, "before-vector-removal", before); err != nil {
		t.Fatal(err)
	}
	const createdAt int64 = 1796083200
	const content = "Search continuity after the event vector upgrade"
	priv, pub := btcec.PrivKeyFromBytes([]byte(strings.Repeat("a", 32)))
	pubkey := hex.EncodeToString(schnorr.SerializePubKey(pub))
	tags := [][]string{{"p", strings.Repeat("a", 64), ""}, {"t", "fixture"}, {"t", "fixture"}}
	canonical, err := json.Marshal([]any{0, pubkey, createdAt, 1, tags, content})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(canonical)
	id := hex.EncodeToString(digest[:])
	signature, err := schnorr.Sign(priv, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	sig := hex.EncodeToString(signature.Serialize())
	raw, err := json.Marshal(map[string]any{
		"id": id, "pubkey": pubkey, "created_at": createdAt, "kind": 1,
		"tags": tags, "content": content, "sig": sig,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json)
		VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb)
	`, id, pubkey, createdAt, 1, sig, content, raw); err != nil {
		t.Fatal(err)
	}

	if err := dbmigrate.Migrate(ctx, pool, "vector-removal"); err != nil {
		t.Fatal(err)
	}
	var hasLegacyVector, eventMatches, searchMatches bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS (
		    SELECT FROM pg_attribute WHERE attrelid='events'::regclass
		      AND attname='content_tsv' AND NOT attisdropped
		), EXISTS (
		    SELECT FROM events WHERE id=$1 AND raw_json=$2::jsonb
		      AND sig=$3 AND content=$4
		), EXISTS (
		    SELECT FROM search_documents WHERE entity_type='note' AND entity_id=$1
		      AND search_tsv @@ plainto_tsquery('simple','continuity')
		)
	`, id, raw, sig, content).Scan(&hasLegacyVector, &eventMatches, &searchMatches); err != nil {
		t.Fatal(err)
	}
	if hasLegacyVector || !eventMatches || !searchMatches {
		t.Fatalf("legacy vector = %v, event preserved = %v, note searchable = %v",
			hasLegacyVector, eventMatches, searchMatches)
	}
	var stored []byte
	if err := pool.QueryRow(ctx, "SELECT raw_json FROM events WHERE id=$1", id).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if result := nostr.ParseAndValidate(stored, nostr.Options{}); result.Err != nil {
		t.Fatalf("reconstruct and validate signed event: %v", result.Err)
	}
}
