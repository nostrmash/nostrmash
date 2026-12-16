package canonicalcodec_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/canonicalcodec"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func signedEvent(tb testing.TB, text string) (model.Event, [][]string) {
	tb.Helper()
	const createdAt int64 = 1796083200
	tags := [][]string{{"t", "fixture"}, {"client", "", "third"}, {"t", "fixture"}}
	return signedFixtureEvent(tb, []byte(strings.Repeat("a", 32)), createdAt, 1, text, tags), tags
}

func signedFixtureEvent(tb testing.TB, key []byte, createdAt int64, kind int, text string, tags [][]string) model.Event {
	tb.Helper()
	priv, pub := btcec.PrivKeyFromBytes(key)
	pubkey := hex.EncodeToString(schnorr.SerializePubKey(pub))
	var canonical bytes.Buffer
	enc := json.NewEncoder(&canonical)
	enc.SetEscapeHTML(false)
	if err := enc.Encode([]any{0, pubkey, createdAt, kind, tags, text}); err != nil {
		tb.Fatal(err)
	}
	digest := sha256.Sum256(bytes.TrimSuffix(canonical.Bytes(), []byte{'\n'}))
	signature, err := schnorr.Sign(priv, digest[:])
	if err != nil {
		tb.Fatal(err)
	}
	id, sig := hex.EncodeToString(digest[:]), hex.EncodeToString(signature.Serialize())
	wire, err := json.Marshal(map[string]any{
		"id": id, "pubkey": pubkey, "sig": sig, "created_at": createdAt,
		"kind": kind, "content": text, "tags": tags, "ext": []any{"", nil, map[string]any{"n": 123}},
	})
	if err != nil {
		tb.Fatal(err)
	}
	stamp := time.Unix(createdAt, 0).UTC()
	return model.Event{ID: id, Pubkey: pubkey, Sig: sig, CreatedAt: createdAt, Kind: kind,
		Content: text, RawJSON: wire, FirstSeenAt: stamp, InsertedAt: stamp}
}

func TestCanonicalCodecMatchesStoredSignedEvent(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "canonical codec"), "canonical_codec")
	if err := store.Migrate(ctx, pool, "canonical-codec"); err != nil {
		t.Fatal(err)
	}
	if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	e, tags := signedEvent(t, "a signed <note> with Unicode Rīga and an \n embedded newline")
	pg := store.NewPostgresStore(pool)
	if err := pg.InsertCanonicalEvent(ctx, e, tags, "wss://fixture.invalid", e.FirstSeenAt); err != nil {
		t.Fatal(err)
	}
	stored, err := pg.GetEventRawByID(ctx, e.ID)
	if err != nil {
		t.Fatal(err)
	}
	e.RawJSON = stored
	prototype, err := canonicalcodec.Pack(e)
	if err != nil {
		t.Fatal(err)
	}
	if len(prototype.ID) != 32 || len(prototype.Pubkey) != 32 || len(prototype.Signature) != 64 {
		t.Fatal("canonical hex did not take the fixed-width path")
	}
	if _, err := pool.Exec(ctx, `
		CREATE TABLE codec_fixture(id bytea PRIMARY KEY, pubkey bytea, signature bytea,
		    created_at bigint, kind integer, content text, mask smallint, residual jsonb)
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO codec_fixture VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
	`, prototype.ID, prototype.Pubkey, prototype.Signature, prototype.CreatedAt, prototype.Kind, prototype.Content, int16(prototype.Mask), prototype.Residual); err != nil {
		t.Fatal(err)
	}
	var row canonicalcodec.Packed
	var mask int16
	var kind int32
	if err := pool.QueryRow(ctx, "SELECT id,pubkey,signature,created_at,kind,content,mask,residual FROM codec_fixture WHERE id=$1", prototype.ID).
		Scan(&row.ID, &row.Pubkey, &row.Signature, &row.CreatedAt, &kind, &row.Content, &mask, &row.Residual); err != nil {
		t.Fatal(err)
	}
	row.Mask, row.Kind = uint16(mask), int(kind)
	residual, textMask, err := canonicalcodec.PackResidual(e)
	if err != nil {
		t.Fatal(err)
	}
	text := e
	if err := pool.QueryRow(ctx, "SELECT $1::jsonb", residual).Scan(&text.RawJSON); err != nil {
		t.Fatal(err)
	}
	readText := func() (model.Event, error) {
		return canonicalcodec.ReconstructTextCheckedRow(text, textMask)
	}

	for _, read := range []struct {
		name        string
		reconstruct func() (model.Event, error)
	}{{"validated JSON", row.Reconstruct}, {"checked JSONB", row.ReconstructCheckedRow}, {"text keys and checked JSONB", readText}} {
		t.Run(read.name, func(t *testing.T) {
			decoded, err := read.reconstruct()
			if err != nil {
				t.Fatal(err)
			}
			if decoded.ID != e.ID || decoded.Pubkey != e.Pubkey || decoded.Sig != e.Sig || decoded.Content != e.Content {
				t.Fatal("decoded canonical columns changed")
			}
			var equal bool
			if err := pool.QueryRow(ctx, "SELECT $1::jsonb=$2::jsonb", stored, decoded.RawJSON).Scan(&equal); err != nil || !equal {
				t.Fatalf("logical JSONB equality=%v err=%v", equal, err)
			}
			if result := nostr.ParseAndValidate(decoded.RawJSON, nostr.Options{}); result.Err != nil {
				t.Fatalf("reconstructed event does not validate: %v", result.Err)
			}
		})
	}
}

func TestCanonicalCodecRetainsUnknownAndConflictingFields(t *testing.T) {
	raw := json.RawMessage(`{"id":null,"pubkey":["legacy"],"created_at":"123","kind":7,"ext":{"n":1},"tags":[["e","",""],["t","a"],["t","a"]]}`)
	e := model.Event{ID: strings.Repeat("A", 64), Pubkey: "x", Kind: 1, CreatedAt: 123, Content: "", RawJSON: raw}
	encoded, err := canonicalcodec.Pack(e)
	if err != nil {
		t.Fatal(err)
	}
	result, err := encoded.Reconstruct()
	if err != nil || result.ID != e.ID || result.Pubkey != e.Pubkey || result.Kind != 1 {
		t.Fatalf("legacy structured fields changed: %+v, %v", result, err)
	}
	var expected, actual map[string]json.RawMessage
	if err := json.Unmarshal(raw, &expected); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(result.RawJSON, &actual); err != nil {
		t.Fatal(err)
	}
	if len(expected) != len(actual) {
		t.Fatalf("raw field count changed: expected=%d actual=%d", len(expected), len(actual))
	}
	for field, original := range expected {
		if string(original) != string(actual[field]) {
			t.Fatalf("legacy raw field %q changed: original=%s actual=%s", field, original, actual[field])
		}
	}
}

func TestCanonicalCodecPreservesEscapedContentThatDiffersFromTheStructuredValue(t *testing.T) {
	const raw = `{"content":"\\n"}`
	event := model.Event{Content: "\\\\n", RawJSON: json.RawMessage(raw)}
	packed, err := canonicalcodec.Pack(event)
	if err != nil {
		t.Fatal(err)
	}
	result, err := packed.Reconstruct()
	if err != nil {
		t.Fatal(err)
	}
	if result.Content != event.Content || !bytes.Equal(result.RawJSON, event.RawJSON) {
		t.Fatalf("conflicting raw and structured content changed: %q, %s", result.Content, result.RawJSON)
	}
}

func TestCanonicalCodecSeparatesLegacyLookupKey(t *testing.T) {
	legacy := strings.Repeat("z", 32)
	validated := hex.EncodeToString([]byte(legacy))
	if bytes.Equal(canonicalcodec.LookupID(legacy), canonicalcodec.LookupID(validated)) {
		t.Fatal("legacy event and validated event share a physical key")
	}
	for _, id := range []string{legacy, validated, "", strings.ToUpper(validated)} {
		packed, err := canonicalcodec.Pack(model.Event{ID: id, RawJSON: json.RawMessage(`{}`)})
		if err != nil {
			t.Fatal(err)
		}
		reconstructed, err := packed.Reconstruct()
		if err != nil || reconstructed.ID != id || !bytes.Equal(packed.ID, canonicalcodec.LookupID(id)) {
			t.Fatalf("lookup did not preserve the exact event ID: %v", err)
		}
	}
}

func BenchmarkCanonicalCodec(b *testing.B) {
	e, _ := signedEvent(b, strings.Repeat("Nostr event content with multilingual текст and 日本語. ", 12))
	packed, err := canonicalcodec.Pack(e)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("pack", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := canonicalcodec.Pack(e); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("hydrate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := packed.Reconstruct(); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("hydrate-checked-jsonb", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := packed.ReconstructCheckedRow(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
