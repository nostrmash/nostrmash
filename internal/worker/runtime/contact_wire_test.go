package runtime

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/api_primal"
	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
)

// Exercise real framing on both sides of the durable worker fixture.
func receiveContactFixture(t *testing.T, st *store.PostgresStore, event model.Event) {
	t.Helper()
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		var req []json.RawMessage
		if c.ReadJSON(&req) != nil || len(req) != 3 || strings.Contains(string(req[2]), "since") {
			t.Error("wrong filter")
			return
		}
		if c.WriteJSON([]any{"EVENT", req[1], event.RawJSON}) != nil || c.WriteJSON([]any{"EOSE", req[1]}) != nil {
			t.Error("short write")
		}
	}))
	defer srv.Close()
	page, err := (backfill.WebsocketFetcher{}).FetchBoundedPage(t.Context(), "ws"+strings.TrimPrefix(srv.URL, "http"), []backfill.PageRequest{{Authors: []string{event.Pubkey}, Kinds: []int{3}, Limit: 1}}, backfill.PageLimits{Timeout: 8 * time.Second, FrameBytes: nostr.ContactListWireBytes + 1024, TotalBytes: 2 << 20, Frames: 32, WireReadBytes: 3 << 20, WireWriteBytes: 64 << 10})
	if err != nil || !page.EOSESeen || len(page.Events) != 1 {
		t.Fatalf("incomplete relay response %v", err)
	}
	p, err := live.NewProcessor(nil, st, nostr.Options{})
	if err != nil {
		t.Fatal(err)
	}
	checked, err := p.ValidateContactCrawlImport(page.Events[0], time.Now())
	if err != nil || !checked.Valid() || checked.Event.ID != event.ID || string(checked.RawJSON) != string(event.RawJSON) {
		t.Fatalf("invalid wire result %v", err)
	}
	if nostr.ParseAndValidate(page.Events[0], nostr.Options{}).Valid() {
		t.Fatal("general ingress was widened")
	}
}

func checkContactResponse(t *testing.T, st *store.PostgresStore, event model.Event) {
	t.Helper()
	g, err := api_primal.NewWSGateway(st, api_primal.WSGatewayOptions{Dialect: api_primal.WSDialectPrimalV1})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /primal/ws/v1", g.Handle)
	s := httptest.NewServer(mux)
	defer s.Close()
	c, response, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http")+"/primal/ws/v1", nil)
	if response != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.SetReadDeadline(time.Now().Add(4 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteJSON([]any{"REQ", "proof", map[string]any{"cache": []any{"contact_list", map[string]any{"pubkey": event.Pubkey, "extended_response": false}}}}); err != nil {
		t.Fatal(err)
	}
	var frame []json.RawMessage
	if err := c.ReadJSON(&frame); err != nil || len(frame) != 3 || string(frame[0]) != `"EVENT"` {
		t.Fatalf("missing frame: %v", err)
	}
	checked := nostr.ValidateContactList(frame[2], nostr.Options{})
	if !checked.Valid() || checked.Event.ID != event.ID || checked.Event.Sig != event.Sig {
		t.Fatal("signed response mismatch")
	}
	if err := c.ReadJSON(&frame); err != nil || len(frame) != 2 || string(frame[0]) != `"EOSE"` {
		t.Fatal("missing EOSE")
	}
}
