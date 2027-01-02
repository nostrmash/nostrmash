package relaylookup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/gorilla/websocket"

	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestBoundedSignedContactListRelayPages(t *testing.T) {
	key, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	tags := make([][]string, 15000)
	for i := range tags {
		tags[i] = []string{"p", fmt.Sprintf("%064x", i+1)}
	}
	const earlier = 1700000030
	large := buildSignedEventWithTags(t, key, earlier, 3, "", tags)
	empty := buildSignedEvent(t, key, earlier+1, 3, "")
	author := large["pubkey"].(string)
	asRaw := func(event map[string]any) json.RawMessage {
		t.Helper()
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	largeRaw, emptyRaw := asRaw(large), asRaw(empty)
	relay := func(raw json.RawMessage, completes bool) string {
		t.Helper()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			upgrader := websocket.Upgrader{}
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer ws.Close()
			var req []json.RawMessage
			if err := ws.ReadJSON(&req); err != nil || len(req) != 3 {
				t.Errorf("unexpected subscription: %v", err)
				return
			}
			var id string
			var filter struct {
				Authors []string
				Kinds   []int
				Since   *int64
				Until   *int64
				Limit   int
			}
			if json.Unmarshal(req[1], &id) != nil || json.Unmarshal(req[2], &filter) != nil ||
				len(filter.Authors) != 1 || filter.Authors[0] != author ||
				len(filter.Kinds) != 1 || filter.Kinds[0] != 3 ||
				filter.Since != nil || filter.Until != nil || filter.Limit != contactPageLimit {
				t.Error("not a bounded exact-author contact query")
				return
			}
			if raw != nil {
				if err := ws.WriteJSON([]any{"EVENT", id, raw}); err != nil {
					t.Error(err)
					return
				}
			}
			if completes {
				if err := ws.WriteJSON([]any{"EOSE", id}); err != nil {
					t.Error(err)
				}
			}
		}))
		t.Cleanup(server.Close)
		return "ws" + strings.TrimPrefix(server.URL, "http")
	}
	fetch := (backfill.WebsocketFetcher{}).FetchBoundedPage
	for _, test := range []struct {
		name   string
		routes []string
		want   [][]byte
		err    error
	}{
		{name: "complete large signed list", routes: []string{relay(largeRaw, true)}, want: [][]byte{largeRaw}},
		{name: "both signed versions survive", routes: []string{relay(largeRaw, true), relay(emptyRaw, true)}, want: [][]byte{largeRaw, emptyRaw}},
		{name: "completed misses stay empty", routes: []string{relay(nil, true), relay(nil, true)}},
		{name: "partial relays return only version evidence", routes: []string{relay(largeRaw, true), relay(emptyRaw, false)}, want: [][]byte{largeRaw, emptyRaw}, err: readmodel.ErrFallbackLookupIncomplete},
	} {
		t.Run(test.name, func(t *testing.T) {
			raws, err := readContactListPages(t.Context(), author, test.routes, fetch)
			if !errors.Is(err, test.err) || len(raws) != len(test.want) {
				t.Fatalf("got %d frames, error %v, want %d frames, error %v", len(raws), err, len(test.want), test.err)
			}
			for i, raw := range raws {
				if !bytes.Equal(raw, test.want[i]) {
					t.Fatalf("frame %d changed", i)
				}
			}
		})
	}
}

func TestBoundedContactListRejectsUnapprovedRoute(t *testing.T) {
	client := NewSplitClient(Config{Bounded: true, EventURLs: []string{"wss://relay.primal.net"}, MaxFanout: 3})
	for _, route := range []string{"wss://example.org", "ws://relay.primal.net", "wss://127.0.0.1"} {
		raw, err := client.FetchBoundedContactList(context.Background(), strings.Repeat("a", 64), []string{route})
		if raw != nil || !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
			t.Fatalf("unapproved route was accepted: %s", route)
		}
	}
}

func TestContactRouteBackoffDoesNotHoldDirectLookups(t *testing.T) {
	now := time.Now()
	client := &Client{now: func() time.Time { return now }}
	routes := []string{"wss://public-relay.example"}
	if !client.contactRoutesReady(routes) {
		t.Fatal("configured route was initially held")
	}
	client.deferContactRoute(routes[0], 10*time.Minute)
	client.deferContactRoute(routes[0], time.Minute)
	now = now.Add(5 * time.Minute)
	if client.contactRoutesReady(routes) || len(client.readyRelays(routes)) != 1 {
		t.Fatal("contact hold shortened or changed unrelated fallback")
	}
	now = now.Add(5 * time.Minute)
	if !client.contactRoutesReady(routes) || len(client.contactCooldownUntil) != 0 {
		t.Fatal("due route did not recover and release cooldown accounting")
	}
}
