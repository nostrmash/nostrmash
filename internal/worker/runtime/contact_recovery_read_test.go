package runtime

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/api_primal"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestPriorRecoveryServesLargeSignedContactList(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "schema 187 recovery read"), "prior_recovery")
	if err := dbmigrate.Migrate(ctx, pool, "prior-recovery"); err != nil {
		t.Fatal(err)
	}
	var cursorBefore string
	if err := pool.QueryRow(ctx, "SELECT to_jsonb(c)::text FROM contact_list_crawl_cursor c WHERE id=1").Scan(&cursorBefore); err != nil {
		t.Fatal(err)
	}

	tags := make([][]string, 15000)
	for i := range tags {
		tags[i] = []string{"p", fmt.Sprintf("%064x", i+1000)}
	}
	event := signedCrawlEvent(t, 187, 111, tags)
	if len(event.RawJSON) <= 256<<10 || !nostr.ValidateContactList(event.RawJSON, nostr.Options{}).Valid() {
		t.Fatal("fixture is outside its expected kind-3 envelope")
	}
	if nostr.ParseAndValidate(event.RawJSON, nostr.Options{}).Valid() {
		t.Fatal("the general ingestion envelope accepted the oversized fixture")
	}
	_, err := pool.Exec(ctx, `
		INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)
		VALUES($1,$2,3,$3,$4,$5,$6)
	`, event.ID, event.Pubkey, event.CreatedAt, event.Sig, event.Content, event.RawJSON)
	if err != nil {
		t.Fatal(err)
	}

	gateway, err := api_primal.NewWSGateway(store.NewPostgresStore(pool), api_primal.WSGatewayOptions{Dialect: api_primal.WSDialectPrimalV1})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /primal/ws/v1", gateway.Handle)
	server := httptest.NewServer(mux)
	defer server.Close()
	client, response, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/primal/ws/v1", nil)
	if response != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.SetReadDeadline(time.Now().Add(4 * time.Second)); err != nil {
		t.Fatal(err)
	}
	filter := map[string]any{"cache": []any{"contact_list", map[string]any{"pubkey": event.Pubkey, "extended_response": false}}}
	if err := client.WriteJSON([]any{"REQ", "recovery", filter}); err != nil {
		t.Fatal(err)
	}
	var frame []json.RawMessage
	if err := client.ReadJSON(&frame); err != nil || len(frame) != 3 || string(frame[0]) != `"EVENT"` || string(frame[1]) != `"recovery"` {
		t.Fatalf("missing signed response: %v", err)
	}
	var original, returned any
	if err := json.Unmarshal(event.RawJSON, &original); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(frame[2], &returned); err != nil || !reflect.DeepEqual(original, returned) {
		t.Fatalf("response changed signed wire fields: %v", err)
	}
	if err := client.ReadJSON(&frame); err != nil || len(frame) != 2 || string(frame[0]) != `"EOSE"` || string(frame[1]) != `"recovery"` {
		t.Fatalf("missing EOSE: %v", err)
	}

	var cursorAfter string
	if err := pool.QueryRow(ctx, "SELECT to_jsonb(c)::text FROM contact_list_crawl_cursor c WHERE id=1").Scan(&cursorAfter); err != nil || cursorAfter != cursorBefore {
		t.Fatalf("signed read changed the frontier: %v", err)
	}
}
