package appapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/api"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/openapitest"
)

func TestOpenRankingIndexedSearchContract(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "Open Ranking search"), "openrankingsearch")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	pgStore := store.NewPostgresStore(pool)
	fallback := &searchFallbackProbe{}
	handlers, err := api.NewHandlersWithOptions(pgStore, api.HandlersOptions{
		Pool:                  pool,
		OpenRankingExtensions: api.OpenRankingExtensions{Search: true},
		QueryOptions:          query.ServiceOptions{FallbackReader: fallback},
	})
	if err != nil {
		t.Fatal(err)
	}
	exact := strings.Repeat("a", 64)
	prefix := strings.Repeat("b", 64)
	for _, profile := range []struct{ key, name string }{{exact, "alice"}, {prefix, "alices-collection"}} {
		id := "metadata-" + profile.key
		if _, err := pool.Exec(ctx, `
			INSERT INTO events (id, pubkey, kind, created_at, sig, content, raw_json)
			VALUES ($1, $2, 0, $3, '', '', '{}')
		`, id, profile.key, time.Now().Add(-30*24*time.Hour).Unix()); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO profiles_latest (pubkey, metadata_event_id, metadata_created_at, profile_json, name, derivation_version)
			VALUES ($1, $2, $3, jsonb_build_object('name', $4::text), $4, 1)
		`, profile.key, id, time.Now().Add(-30*24*time.Hour).Unix(), profile.name); err != nil {
			t.Fatal(err)
		}
	}

	mux := http.NewServeMux()
	registerDeclaredRoutes(mux, http.NewServeMux(), openRankingRoutes(handlers, api.OpenRankingExtensions{Search: true}))
	server := api.WithOpenRankingHTTP(api.WithDBAcquireBudget(pool, mux), api.OpenRankingExtensions{Search: true})
	doc := openapitest.Document(t)
	request := func(method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Allow-Origin") != "*" {
			t.Fatalf("%s %s: got %d %v %s", method, path, rec.Code, rec.Header(), rec.Body.String())
		}
		if method != http.MethodOptions {
			var payload map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
				t.Fatal(err)
			}
			openapitest.ValidateResponse(t, doc, strings.ToLower(method), path, payload)
		}
		return rec
	}
	capabilities := request(http.MethodGet, api.OpenRankingCapabilitiesPath, "")
	if !strings.Contains(capabilities.Body.String(), "nostrmash-profile-relevance-v1") {
		t.Fatalf("optional search capability absent: %s", capabilities.Body.String())
	}
	if preflight := request(http.MethodOptions, api.OpenRankingSearchPath, ""); !strings.Contains(preflight.Header().Get("Access-Control-Allow-Methods"), "POST") {
		t.Fatalf("search preflight does not advertise POST: %v", preflight.Header())
	}
	for _, test := range []struct {
		body string
		want []string
	}{
		{`{"query":"alice"}`, []string{exact, prefix}},
		{`{"query":"alice","limit":1}`, []string{exact}},
		{fmt.Sprintf(`{"query":%q,"pov":"ignored-for-global"}`, exact), []string{exact}},
		{fmt.Sprintf(`{"query":%q}`, strings.Repeat("c", 64)), nil},
	} {
		rec := request(http.MethodPost, api.OpenRankingSearchPath, test.body)
		var payload struct {
			Results []struct {
				Pubkey string
				Rank   int
			}
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil || len(payload.Results) != len(test.want) {
			t.Fatalf("query %s returned %s, error %v", test.body, rec.Body.String(), err)
		}
		for i, key := range test.want {
			if result := payload.Results[i]; result.Pubkey != key || result.Rank != len(test.want)-i {
				t.Fatalf("query %s wrong order or rank: %+v", test.body, payload.Results)
			}
		}
	}
	smokeNpubWorldClient(t, server, exact, "search")

	if fallback.calls != 0 {
		t.Fatalf("indexed search attempted %d relay fallbacks", fallback.calls)
	}
}

type searchFallbackProbe struct{ calls int }

func (p *searchFallbackProbe) FetchProfilesByPubkeys(context.Context, []string) (map[string]readmodel.ObservedProfile, error) {
	p.calls++
	return nil, errors.New("unexpected relay profile fallback")
}

func (p *searchFallbackProbe) FetchEventsByIDs(context.Context, []string) (map[string]json.RawMessage, error) {
	p.calls++
	return nil, errors.New("unexpected relay event fallback")
}
