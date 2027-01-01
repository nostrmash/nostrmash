package appapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/relaylookup"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestAuthorReadRequiresNoteVisibility(t *testing.T) {
	raw := json.RawMessage(signedAuthorPayload(t, 1, time.Now().Unix(), [][]string{}))
	result := nostr.ParseAndValidate(raw, nostr.Options{})
	if !result.Valid() {
		t.Fatal("invalid fixture")
	}
	var upgrader websocket.Upgrader
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		var req []json.RawMessage
		if err := conn.ReadJSON(&req); err != nil || len(req) < 3 {
			t.Error("expected request")
			return
		}
		if err := conn.WriteJSON([]any{"EVENT", req[1], raw}); err != nil {
			t.Error(err)
			return
		}
		if err := conn.WriteJSON([]any{"EOSE", req[1]}); err != nil {
			t.Error(err)
		}
	}))
	defer relay.Close()
	dest := "ws" + strings.TrimPrefix(relay.URL, "http")
	c := relaylookup.NewClient([]string{dest}, time.Second, 1)
	// No reader is available to authorize a signed kind-1 read-through.
	r := query.AdaptFallbackReader(guardedFallbackReader{Client: c}).(interface {
		FetchEventsByAuthor(context.Context, string, []int, int) ([]json.RawMessage, error)
		FetchEventsByAuthorOnRelays(context.Context, string, []int, int, []string) ([]json.RawMessage, error)
	})
	key := result.Event.Pubkey
	ctx := t.Context()
	rows, err := c.FetchEventsByAuthor(ctx, key, []int{1}, 10)
	if err != nil || len(rows) != 1 {
		t.Fatalf("expected one candidate %d %v", len(rows), err)
	}
	base, e1 := r.FetchEventsByAuthor(ctx, key, []int{1}, 10)
	extra, e2 := r.FetchEventsByAuthorOnRelays(ctx, key, []int{1}, 10, []string{dest})
	if !errors.Is(e1, readmodel.ErrAuthorVisibilityUnavailable) || !errors.Is(e2, readmodel.ErrAuthorVisibilityUnavailable) || len(base) != 0 || len(extra) != 0 {
		t.Errorf("unauthorized result counts base=%d extra=%d", len(base), len(extra))
	}
	for _, allow := range []bool{false, true} {
		checked := 0
		reader := guardedFallbackReader{Client: c, store: noteVisibilityCheck(func(_ context.Context, batch []store.GuardedNoteSource) (map[string]bool, error) {
			checked++
			if len(batch) != 1 || batch[0].ID != result.Event.ID || batch[0].Pubkey != key || batch[0].CreatedAt != result.Event.CreatedAt {
				t.Fatal("expected signed note identity")
			}
			return map[string]bool{result.Event.ID: allow}, nil
		})}
		for _, extra := range [][]string{nil, {dest}} {
			got, err := reader.FetchEventsByAuthorOnRelays(ctx, key, []int{1}, 10, extra)
			if err != nil || allow != (len(got) == 1) || len(got) > 1 {
				t.Fatalf("allow=%v results=%d err=%v", allow, len(got), err)
			}
		}
		if checked != 2 {
			t.Fatalf("expected one check per fetch, got %d", checked)
		}
	}

}

func signedAuthorPayload(t *testing.T, kind int, createdAt int64, tags [][]string) []byte {
	t.Helper()
	priv, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatalf("new private key: %v", err)
	}
	pubkey := hex.EncodeToString(schnorr.SerializePubKey(priv.PubKey()))
	content := "hello"
	canonical, err := json.Marshal([]any{0, pubkey, createdAt, kind, tags, content})
	if err != nil {
		t.Fatalf("marshal canonical event: %v", err)
	}
	sum := sha256.Sum256(canonical)
	sig, err := schnorr.Sign(priv, sum[:])
	if err != nil {
		t.Fatalf("sign event: %v", err)
	}
	payload, err := json.Marshal(map[string]any{
		"id":         hex.EncodeToString(sum[:]),
		"pubkey":     pubkey,
		"created_at": createdAt,
		"kind":       kind,
		"tags":       tags,
		"content":    content,
		"sig":        hex.EncodeToString(sig.Serialize()),
	})
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	return payload
}

func TestAuthorPageVisibility(t *testing.T) {
	a := json.RawMessage(`{"id":"a","kind":1,"pubkey":"p","created_at":13}`)
	b := json.RawMessage(`{"id":"b","kind":1,"pubkey":"p","created_at":14}`)
	gone := json.RawMessage(`{"id":"gone","kind":1,"tags":[["expiration","100"]]}`)
	bridge := json.RawMessage(`{"id":"bridge","kind":1,"tags":[["proxy","https://example.invalid/1","activitypub"]]}`)
	bridge2 := json.RawMessage(`{"id":"bridge2","kind":1,"tags":[["proxy","https://example.invalid/2","activitypub"]]}`)
	article := json.RawMessage(`{"id":"article","kind":30023}`)
	for _, tc := range []struct {
		name   string
		policy error
		fail   bool
		want   []json.RawMessage
		ids    []string
	}{
		{"read-through", nil, false, []json.RawMessage{a, bridge, article, bridge2}, []string{"a", "b", "bridge", "bridge2"}},
		{"withhold", readmodel.ErrEventWithheld, false, []json.RawMessage{a, article}, []string{"a", "b"}},
		{"unknown", readmodel.ErrBridgePolicyUnavailable, false, nil, nil},
		{"visibility error", nil, true, nil, []string{"a", "b", "bridge", "bridge2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks, reads := 0, 0
			r := guardedFallbackReader{
				checkBridge: func(context.Context) error { checks++; return tc.policy },
				store: noteVisibilityCheck(func(_ context.Context, notes []store.GuardedNoteSource) (map[string]bool, error) {
					reads++
					if len(notes) != len(tc.ids) {
						t.Fatalf("checked %d items", len(notes))
					}
					for i, v := range notes {
						if v.ID != tc.ids[i] {
							t.Fatal("wrong visibility set")
						}
					}
					if notes[0].CreatedAt != 13 || notes[0].Pubkey != "p" {
						t.Fatal("lost signed fields")
					}
					if tc.fail {
						return map[string]bool{"a": true}, errors.New("interrupted read")
					}
					return map[string]bool{"a": true, "bridge": true, "bridge2": true}, nil
				}),
			}
			got, err := r.visibleAuthorRows(t.Context(), []json.RawMessage{a, b, gone, bridge, article, bridge2})
			if checks != 1 || reads > 1 || (tc.ids != nil) != (reads == 1) {
				t.Fatalf("checks=%d reads=%d", checks, reads)
			}
			if (tc.want == nil && !errors.Is(err, readmodel.ErrAuthorVisibilityUnavailable)) || (tc.want != nil && err != nil) || !slices.EqualFunc(got, tc.want, func(x, y json.RawMessage) bool { return string(x) == string(y) }) {
				t.Fatalf("rows=%d err=%v", len(got), err)
			}
		})
	}
	r := guardedFallbackReader{}
	if got, err := r.visibleAuthorRows(t.Context(), []json.RawMessage{article, gone}); err != nil || len(got) != 1 || string(got[0]) != string(article) {
		t.Fatal("unrelated kind or expired note")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		ctx context.Context
		row json.RawMessage
	}{
		{canceled, article}, {t.Context(), bridge}, {t.Context(), json.RawMessage(`{}`)},
	} {
		if got, err := r.visibleAuthorRows(tc.ctx, []json.RawMessage{tc.row}); !errors.Is(err, readmodel.ErrAuthorVisibilityUnavailable) || len(got) > 0 {
			t.Fatal("ambiguous result")
		}
	}
}
