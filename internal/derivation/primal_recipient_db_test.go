package derivation

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestDeriveEventBundleMixedNotificationRecipients(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "malformed notification recipient"), "primal_recipient")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	h := NewHandlers(pool)
	if err := EnsureRegisteredDerivations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only;
		ALTER TABLE event_references ENABLE TRIGGER lifecycle_write_barrier;`); err != nil {
		t.Fatal(err)
	}
	act := func(generation int64) lifecycle.Effective {
		t.Helper()
		digest := fmt.Sprintf("%064x", generation)
		if _, err := pool.Exec(ctx, `INSERT INTO lifecycle_policy_generations(generation,digest,effective_policy)
			 VALUES ($1,$2,jsonb_build_object('generation',$1::bigint,'digest',$2::text,'version',1,'application','preview'))`, generation, digest); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=$1,active_digest=$2 WHERE singleton`, generation, digest); err != nil {
			t.Fatal(err)
		}
		return lifecycle.Effective{Generation: uint64(generation), Digest: digest}
	}
	servingCtx := lifecycle.WithServingGeneration(ctx, act(1))
	private, public := btcec.PrivKeyFromBytes([]byte("disposable notification fixture key"))
	author := hex.EncodeToString(schnorr.SerializePubKey(public))
	_, validPublic := btcec.PrivKeyFromBytes([]byte("disposable valid recipient"))
	recipient := hex.EncodeToString(schnorr.SerializePubKey(validPublic))
	_, otherPublic := btcec.PrivKeyFromBytes([]byte("disposable second recipient"))
	other := hex.EncodeToString(schnorr.SerializePubKey(otherPublic))
	created := time.Now().Add(-time.Minute).Unix()

	for _, size := range []int{1494, 1559} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			// A repeated character compresses below the B-tree limit. Use
			// deterministic, poorly compressible printable input instead.
			var malformed strings.Builder
			for i := 0; malformed.Len() < size; i++ {
				digest := sha256.Sum256([]byte(fmt.Sprintf("fixture/%d/%d", size, i)))
				malformed.WriteString(string(digest[:]))
			}
			rawBytes := []byte(malformed.String()[:size])
			for i := range rawBytes {
				rawBytes[i] = '!' + rawBytes[i]%90
			}
			tags := [][]string{
				{"p", string(rawBytes)}, {"p"}, {"p", recipient + "0"},
				{"p", " " + recipient}, {"p", recipient}, {"p", strings.ToUpper(recipient)},
				{"p", recipient, "wss://fixture.invalid"}, {"p", author}, {"p", other},
			}
			const content = "valid signed note"
			var serialized bytes.Buffer
			encoder := json.NewEncoder(&serialized)
			encoder.SetEscapeHTML(false)
			if err := encoder.Encode([]any{0, author, created, 1, tags, content}); err != nil {
				t.Fatal(err)
			}
			digest := sha256.Sum256(bytes.TrimSuffix(serialized.Bytes(), []byte("\n")))
			id := hex.EncodeToString(digest[:])
			sig, err := schnorr.Sign(private, digest[:])
			if err != nil {
				t.Fatal(err)
			}
			signature := hex.EncodeToString(sig.Serialize())
			raw, err := json.Marshal(map[string]any{
				"id": id, "pubkey": author, "created_at": created, "kind": 1, "tags": tags, "content": content, "sig": signature,
			})
			if err != nil {
				t.Fatal(err)
			}
			if parsed := nostr.ParseAndValidate(raw, nostr.Options{}); !parsed.Valid() {
				t.Fatalf("signed event rejected: %v", parsed.Err)
			}
			if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
				VALUES($1,$2,$3,1,$4,$5,$6)`, id, author, created, signature, content, raw); err != nil {
				t.Fatal(err)
			}

			if err := h.DeriveEventBundle(servingCtx, id); err != nil {
				t.Fatalf("derive bundle: %v", err)
			}
			newCtx := lifecycle.WithServingGeneration(ctx, act(int64(size)))
			if err := h.DeriveEventBundle(servingCtx, id); err == nil || !strings.Contains(err.Error(), "stale generation") {
				t.Fatalf("old worker replay after policy cutover: %v", err)
			}
			if err := h.DeriveEventBundle(newCtx, id); err != nil {
				t.Fatalf("replay on current generation: %v", err)
			}
			servingCtx = newCtx

			var intact bool
			var notices, unread, otherUnread int
			if err := pool.QueryRow(ctx, `SELECT raw_json=$2::jsonb,
				(SELECT count(*) FROM primal_notifications WHERE args->>'you_were_mentioned_in'=$1)
				FROM events WHERE id=$1`, id, raw).Scan(&intact, &notices); err != nil {
				t.Fatal(err)
			}
			if err := pool.QueryRow(ctx, `SELECT cnt FROM primal_notification_counts WHERE pubkey=$1 AND type=7`, recipient).Scan(&unread); err != nil {
				t.Fatal(err)
			}
			wantUnread := 1
			if size == 1559 {
				wantUnread = 2
			}
			if err := pool.QueryRow(ctx, `SELECT cnt FROM primal_notification_counts WHERE pubkey=$1 AND type=7`, other).Scan(&otherUnread); err != nil {
				t.Fatal(err)
			}
			if !intact || notices != 2 || unread != wantUnread || otherUnread != wantUnread {
				t.Fatalf("canonical intact=%t, notices=%d, unread=(%d,%d); want true, 2, (%d,%d)", intact, notices, unread, otherUnread, wantUnread, wantUnread)
			}
		})
	}
}
