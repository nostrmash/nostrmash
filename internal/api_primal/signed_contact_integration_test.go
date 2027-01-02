package api_primal

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestSignedContactGateway(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "signed_contact_ws"), "signed_contact_ws")
	derivationbootstrap.MustMigrate(t, ctx, pool, "test")
	var remote atomic.Pointer[json.RawMessage]
	var incomplete atomic.Bool
	gateway := mustNewWSGateway(t, store.NewPostgresStore(pool), WSGatewayOptions{
		Dialect: WSDialectPrimalV1,
		QueryOptions: query.ServiceOptions{ContactListFallback: func(context.Context, string) ([]json.RawMessage, error) {
			var raw []json.RawMessage
			if observed := remote.Load(); observed != nil {
				raw = []json.RawMessage{*observed}
			}
			if incomplete.Load() {
				return raw, readmodel.ErrFallbackLookupIncomplete
			}
			return raw, nil
		}},
	})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /primal/ws/v1", gateway.Handle)
	server := httptest.NewServer(mux)
	defer server.Close()
	c, response, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/primal/ws/v1", nil)
	if response != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fixture, err := os.ReadFile("../ingestor/runtime/testdata/contact-crawl-events.json")
	if err != nil {
		t.Fatal(err)
	}
	var data struct{ Synthetic map[string]json.RawMessage }
	if err = json.Unmarshal(fixture, &data); err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	prior := nostr.ParseAndValidate(data.Synthetic["prior"], nostr.Options{}).Event
	add := func(key string) *nostr.Event {
		t.Helper()
		raw := data.Synthetic[key]
		p := nostr.ParseAndValidate(raw, nostr.Options{})
		if !p.Valid() {
			t.Fatal(key)
		}
		e := p.Event
		exec(`INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)VALUES($1,$2,3,$3,$4,$5,$6)`, e.ID, e.Pubkey, e.CreatedAt, e.Sig, e.Content, raw)
		return e
	}
	check := func(sub, id string, notice bool) {
		t.Helper()
		deadline := time.Now().Add(4 * time.Second)
		if err := c.SetReadDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		if err := c.WriteJSON([]any{"REQ", sub, map[string]any{"cache": []any{"contact_list", map[string]any{"pubkey": prior.Pubkey, "extended_response": false}}}}); err != nil {
			t.Fatal(err)
		}
		var got string
		var rejected bool
		for range 3 {
			var f []json.RawMessage
			if err := c.ReadJSON(&f); err != nil {
				t.Fatal(sub, err)
			}
			if len(f) < 2 || string(f[1]) != "\""+sub+"\"" {
				t.Fatal("wrong subscription", sub)
			}
			switch string(f[0]) {
			case `"EVENT"`:
				if len(f) != 3 || got != "" {
					t.Fatal(sub, "duplicate")
				}
				verified := nostr.ParseAndValidate(f[2], nostr.Options{})
				if !verified.Valid() || verified.Event.Pubkey != prior.Pubkey || verified.Event.Kind != 3 {
					t.Fatal(sub, "invalid signed result")
				}
				got = verified.Event.ID
			case `"NOTICE"`:
				rejected = true
			case `"EOSE"`:
				if got != id || notice != rejected {
					t.Fatalf("%s wrong winner or rejection: got %q, notice %v", sub, got, rejected)
				}
				return
			default:
				t.Fatal(sub, "unexpected frame")
			}
		}
		t.Fatal(sub, "missing EOSE")
	}
	check("missing", "", false)
	signedEmpty := data.Synthetic["later"]
	emptyResult := nostr.ValidateContactList(signedEmpty, nostr.Options{})
	if !emptyResult.Valid() {
		t.Fatal("invalid signed empty fixture")
	}
	remote.Store(&signedEmpty)
	incomplete.Store(true)
	check("remote-partial", "", true)
	remote.Store(nil)
	incomplete.Store(false)
	check("known-newer-withholds-negative", "", true)
	remote.Store(&signedEmpty)
	check("remote-signed-empty", emptyResult.Event.ID, false)
	remote.Store(nil)
	add("prior")
	check("known-newer-withholds-prior", "", true)
	tie := add("tie")
	check("known-newer-withholds-tie", "", true)
	empty := add("later")
	check("empty", empty.ID, false)
	exec(`UPDATE events SET raw_json=jsonb_set(raw_json,'{sig}',to_jsonb($1::text)) WHERE id=$2`, strings.Repeat("0", 128), empty.ID)
	check("bad", "", true)
	exec(`INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json) VALUES('deletion',$1,5,1700000005,'fixture','','{}')`, prior.Pubkey)
	exec(`INSERT INTO deletion_events(event_id,deleter_pubkey,target_event_id,created_at,derivation_version) VALUES('deletion',$1,$2,1700000005,1)`, prior.Pubkey, empty.ID)
	check("deleted", min(tie.ID, prior.ID), false)
	exec(`INSERT INTO deletion_addresses(event_id,pubkey,kind,d_tag,created_at) VALUES('deletion',$1,3,'',1700000005)`, prior.Pubkey)
	check("coordinate", "", false)
	remote.Store(&signedEmpty)
	check("remote-deleted-coordinate", "", true)
	remote.Store(nil)
	exec(`INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json) SELECT lpad(to_hex(i),64,'f'),$1,3,1700000100,'fixture','','{}' FROM generate_series(1,65) i`, prior.Pubkey)
	check("overflow", "", true)
}
