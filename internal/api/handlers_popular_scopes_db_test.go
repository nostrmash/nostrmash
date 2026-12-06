package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/relayintel"
	"github.com/nostrmash/nostrmash/internal/relayregistry"
	"github.com/nostrmash/nostrmash/internal/relayurl"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestPopularRelaysRejectsUnknownScope(t *testing.T) {
	for _, query := range []string{"?scope=unknown", "?scope="} {
		rec := httptest.NewRecorder()
		Handlers{}.GetPopularRelays(rec, httptest.NewRequest(http.MethodGet, "/api/v1/relays/popular"+query, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status=%d body=%s", query, rec.Code, rec.Body)
		}
	}
}

func TestPopularRelayScopes(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "popular relay scopes"), "popularscopes")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	h := Handlers{pool: pool}
	request := func(query string, status int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		h.GetPopularRelays(w, httptest.NewRequest(http.MethodGet, "/api/v1/relays/popular"+query, nil))
		if w.Code != status {
			t.Fatalf("%s: status=%d, want %d; body=%s", query, w.Code, status, w.Body)
		}
		return w
	}
	check := func(query string, scope relayregistry.PopularScope, total int, want ...string) {
		t.Helper()
		w := request(query, http.StatusOK)
		var got popularRelaysResponse
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.Scope != scope || got.Total != total || got.Relays == nil || len(got.Relays) != len(want) {
			t.Fatalf("%s: %s", query, w.Body)
		}
		for i, entry := range got.Relays {
			if actual := fmt.Sprintf("%s:%d", entry.NormalizedURL, entry.DistinctUsers); actual != want[i] {
				t.Fatalf("%s: got %s at rank %d, want %s", query, actual, i+1, want[i])
			}
			if entry.NormalizedURL == "wss://a.example" && (!entry.InRegistry || entry.AdmissionState == "") {
				t.Fatalf("%s: registry metadata absent for %s", query, entry.NormalizedURL)
			}
			if entry.NormalizedURL == "wss://b.example" && entry.InRegistry {
				t.Fatalf("%s: unregistered relay marked in registry", query)
			}
		}
	}

	request("?scope=public", http.StatusServiceUnavailable)
	if err := relayintel.RecordStatsFailure(ctx, pool, fmt.Errorf("first refresh failed")); err != nil {
		t.Fatal(err)
	}
	request("?scope=public", http.StatusServiceUnavailable)
	if err := relayintel.RefreshStats(ctx, pool, "", 0); err != nil {
		t.Fatal(err)
	}
	check("?scope=public", "public", 0)

	a, b := "wss://a.example", "wss://b.example"
	dm, blocked := "wss://dm.example", "wss://blocked.example"
	project := func(account, kind int, content string, tags ...[]string) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		in := relayintel.EventInput{
			Pubkey: fmt.Sprintf("%064x", account), EventID: fmt.Sprintf("%064x", account*100000+kind),
			Kind: kind, CreatedAt: int64(kind + 10), Content: content, Tags: tags,
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
			VALUES ($1, $2, $3, $4, repeat('a', 128), $5, '{}'::jsonb)
		`, in.EventID, in.Pubkey, in.CreatedAt, in.Kind, in.Content); err != nil {
			t.Fatal(err)
		}
		err = relayintel.Project(ctx, tx, in)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for account := 1; account <= 3; account++ {
		project(account, 10002, "",
			[]string{"r", "wss://A.EXAMPLE/"},
			[]string{"r", a, "read"},
			[]string{"r", b, "write"},
			[]string{"r", blocked},
			[]string{"r", "wss://localhost"},
			[]string{"r", "ws://cleartext.example"},
			[]string{"r", "wss://purplepag.es"},
		)
		project(account+10, 10050, "", []string{"relay", dm})
	}
	project(4, 3, `{"wss://a.example":{"read":true},"wss://b.example":{"read":true}}`)
	project(5, 3, `{"wss://a.example":{"write":true}}`)
	project(5, 10002, "", []string{"r", b, "write"})
	project(6, 3, `{"wss://a.example":{"read":true,"write":true}}`)
	project(6, 10002, "")
	project(7, 10002, "", []string{"r", "wss://below-cutoff.example"})
	project(8, 10002, "", []string{"r", a, "read"})

	project(1, 10050, "", []string{"relay", a})
	registry := relayregistry.NewStore(pool)
	for endpoint, count := range map[string]int{a: 9, dm: 14, blocked: 50, "wss://localhost": 80, "wss://below-cutoff.example": 2} {
		key := relayurl.CanonicalKey(endpoint)
		if err := registry.UpsertDiscoveredRelay(ctx, key, endpoint, count, 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `UPDATE relay_registry SET manual_policy = 'blocked' WHERE normalized_url = $1`, blocked); err != nil {
		t.Fatal(err)
	}
	if err := relayintel.RefreshStats(ctx, pool, "", 0); err != nil {
		t.Fatal(err)
	}
	check("?scope=public&limit=1", "public", 2, a+":5")
	check("?scope=public", "public", 2, a+":5", b+":5")
	check("?scope=public_inbox", "public_inbox", 1, a+":5")
	check("?scope=public_outbox", "public_outbox", 2, b+":4", a+":3")
	check("?scope=dm_inbox", "dm_inbox", 1, dm+":3")
	check("?limit=1", "", 2, dm+":14")
	var oldShape map[string]json.RawMessage
	if err := json.Unmarshal(request("", http.StatusOK).Body.Bytes(), &oldShape); err != nil {
		t.Fatal(err)
	}
	if oldShape["scope"] != nil || len(oldShape) != 3 || !reflect.DeepEqual(oldShape["limit"], json.RawMessage("50")) {
		t.Fatalf("omitted scope response fields: %v", oldShape)
	}
	if _, err := pool.Exec(ctx, `UPDATE relay_intel_snapshot SET computed_at = computed_at + interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	request("?scope=public_outbox", http.StatusServiceUnavailable)
	if err := relayintel.RefreshStats(ctx, pool, "", time.Hour); err != nil {
		t.Fatalf("upgrade refresh was skipped: %v", err)
	}
}
