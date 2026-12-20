package appapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/api_primal"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestPrimalPublicationAcrossDurableLifecycleCut(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "serving publication"), "publication_cut")
	if err := store.EnsureSchemaReady(ctx, pool, "publication-cut", true); err != nil {
		t.Fatal(err)
	}
	policy, err := config.ResolveLifecyclePolicy([]byte(`{"version":2,"generation":1,"preset":"balanced",
		"capacity":{"postgres_bytes":12000000000,"search_bytes":5000000000,"free_reserve_bytes":1000000000}}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ProposeLifecyclePolicy(ctx, pool, policy, store.LifecycleProposalRef{}); err != nil {
		t.Fatal(err)
	}
	gateway, err := newPrimalV1Gateway(store.NewPostgresStore(pool), api_primal.WSGatewayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(gateway.Handle))
	defer server.Close()
	conn, response, err := websocket.DefaultDialer.DialContext(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if response != nil && response.Body != nil {
		defer response.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}

	key, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	published := func(sub string, event relaySignedFixture, accepted bool, message string) {
		t.Helper()
		filter := map[string]any{"cache": []any{"broadcast_events", map[string]any{"event": event}}}
		if err := conn.WriteJSON([]any{"REQ", sub, filter}); err != nil {
			t.Fatal(err)
		}
		got := readPrimalLocalPublication(t, conn, sub, event.ID)
		if got[2] != accepted || got[3] != message {
			t.Fatalf("%s: unexpected local response %v", sub, got)
		}
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM events WHERE id=$1)`, event.ID).Scan(&exists); err != nil || exists != accepted {
			t.Fatalf("%s: local event present=%t, want=%t: %v", sub, exists, accepted, err)
		}
	}
	legacy := signPublicationFixture(t, key, now.Add(-time.Hour), 1, "present before expiry frontier")
	published("legacy", legacy, true, "")

	// Only this fixture removes the production Legacy constraint. The
	// application keeps its existing positive-startup refusal until the rest
	// of its readers and writers are ready for a non-Legacy boot.
	if _, err := pool.Exec(ctx, `ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only;
		ALTER TABLE events ENABLE TRIGGER lifecycle_write_barrier;
		ALTER TABLE event_relays ENABLE TRIGGER lifecycle_write_barrier;`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=$1,active_digest=$2,canonical_closed_before=$3
		WHERE singleton`, policy.Generation, policy.Digest, now.Add(-time.Minute).Unix()); err != nil {
		t.Fatal(err)
	}
	fresh := signPublicationFixture(t, key, now, 1, "new under the active generation")
	published("active", fresh, true, "")
	published("duplicate", legacy, true, "duplicate: already stored locally")
	old := signPublicationFixture(t, key, now.Add(-time.Hour), 1, "missing behind the frontier")
	published("closed", old, false, "blocked: local deployment policy")
	census := signPublicationFixture(t, key, now, 1244, "census is not a local publication contract")
	published("census", census, false, "blocked: local deployment policy")
	if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=0,active_digest=NULL WHERE singleton`); err != nil {
		t.Fatal(err)
	}
	published("reverted", old, false, "blocked: local deployment policy")
}

func readPrimalLocalPublication(t *testing.T, conn *websocket.Conn, sub, id string) []any {
	t.Helper()
	var reply []any
	for range 8 {
		var frame []json.RawMessage
		if err := conn.ReadJSON(&frame); err != nil {
			t.Fatal(err)
		}
		if len(frame) < 2 || string(frame[1]) != `"`+sub+`"` {
			continue
		}
		if string(frame[0]) == `"EOSE"` {
			if len(reply) != 4 || reply[0] != "OK" || reply[1] != id {
				t.Fatalf("no matching publication result: %v", reply)
			}
			return reply
		}
		if len(frame) != 3 || string(frame[0]) != `"EVENT"` {
			continue
		}
		var event struct{ Content string }
		var result []struct {
			Responses [][]json.RawMessage
		}
		if err := json.Unmarshal(frame[2], &event); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(event.Content), &result); err != nil || len(result) != 1 ||
			len(result[0].Responses) != 1 || len(result[0].Responses[0]) != 2 ||
			string(result[0].Responses[0][0]) != `"wss://local.nostrmash"` {
			t.Fatalf("unexpected broadcast result: %s (%v)", event.Content, err)
		}
		if err := json.Unmarshal(result[0].Responses[0][1], &reply); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("publication did not finish in one bounded response")
	return nil
}

func signPublicationFixture(t *testing.T, signer *btcec.PrivateKey, at time.Time, kind int, content string) relaySignedFixture {
	t.Helper()
	event := relaySignedFixture{Kind: kind, CreatedAt: at.Unix(), Content: content, Tags: [][]string{},
		PubKey: hex.EncodeToString(schnorr.SerializePubKey(signer.PubKey()))}
	signed, err := json.Marshal([]any{0, event.PubKey, event.CreatedAt, event.Kind, event.Tags, event.Content})
	if err != nil {
		t.Fatal(err)
	}
	id := sha256.Sum256(signed)
	sig, err := schnorr.Sign(signer, id[:])
	if err != nil {
		t.Fatal(err)
	}
	event.ID = hex.EncodeToString(id[:])
	event.Sig = hex.EncodeToString(sig.Serialize())
	return event
}
