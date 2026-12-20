package appapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/api"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/openapitest"
)

func TestGlobalRecommendationsNativeAndOpenRanking(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "recommendations"), "recommendations")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	server := func(enabled bool) http.Handler {
		t.Helper()
		extensions := api.OpenRankingExtensions{Recommendations: enabled}
		h, err := api.NewHandlersWithOptions(store.NewPostgresStore(pool), api.HandlersOptions{
			Pool: pool, OpenRankingMaxScoreAge: time.Hour, OpenRankingExtensions: extensions,
		})
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("GET /api/v1/discovery/profiles/recommended", h.GetGlobalRecommendations)
		registerDeclaredRoutes(mux, http.NewServeMux(), openRankingRoutes(h, extensions))
		return api.WithOpenRankingHTTP(mux, extensions)
	}
	doc := openapitest.Document(t)
	request := func(s http.Handler, method, path, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		s.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("%s %s: got %d: %s", method, path, rec.Code, rec.Body.String())
		}
		return rec
	}
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}

	const native = "/api/v1/discovery/profiles/recommended"
	const ore = api.OpenRankingRecommendationsPath
	disabled, enabled := server(false), server(true)
	request(disabled, http.MethodGet, native, "", http.StatusNotFound)
	request(disabled, http.MethodPost, ore, "{}", http.StatusNotFound)
	if caps := request(disabled, http.MethodGet, api.OpenRankingCapabilitiesPath, "", http.StatusOK); strings.Contains(caps.Body.String(), ore) {
		t.Fatal("inactive route advertised")
	}
	caps := request(enabled, http.MethodGet, api.OpenRankingCapabilitiesPath, "", http.StatusOK)
	if !strings.Contains(caps.Body.String(), ore) || !strings.Contains(caps.Body.String(), "nostrmash-global-profile-reputation-v1") {
		t.Fatalf("recommendations not advertised: %s", caps.Body.String())
	}
	if preflight := request(enabled, http.MethodOptions, ore, "", http.StatusOK); preflight.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatal("missing provider CORS")
	}
	request(enabled, http.MethodPost, ore, "{}", http.StatusServiceUnavailable)
	request(enabled, http.MethodPost, ore, `{"algorithm":"personalized"}`, http.StatusUnprocessableEntity)
	request(enabled, http.MethodPost, ore, `{"limit":101}`, http.StatusUnprocessableEntity)

	a, b, moderation, missing := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64)
	exec(`
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		SELECT k, k, 100, 0, '', '', '{}' FROM unnest($1::text[]) k
	`, []string{a, b, moderation})
	exec(`
		INSERT INTO profiles_latest (pubkey, metadata_event_id, metadata_created_at, derivation_version)
		SELECT k, k, 100, 1 FROM unnest($1::text[]) k
	`, []string{a, b, moderation})
	exec("INSERT INTO spam_accounts (pubkey) VALUES ($1)", moderation)
	exec("INSERT INTO trust_runs (derivation_name, target_version, status) VALUES ('test', 1, 'running')")
	request(enabled, http.MethodPost, ore, "{}", http.StatusAccepted)
	exec("UPDATE trust_runs SET status='succeeded', finished_at=now()")
	exec(`
		INSERT INTO trust_scores_global (pubkey, score, rank, run_id, derivation_name, target_version)
		SELECT k.pubkey, k.score, k.idx, r.id, 'test', 1 FROM trust_runs r
		CROSS JOIN unnest($1::text[], $2::double precision[]) WITH ORDINALITY AS k(pubkey, score, idx)
	`, []string{missing, moderation, b, a}, []float64{0.9, 0.8, 0.7, 0.7})

	response := request(enabled, http.MethodPost, ore, `{"limit":2}`, http.StatusOK)
	var payload map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	openapitest.ValidateResponse(t, doc, "post", ore, payload)
	var provider struct {
		Results []readmodel.Recommendation `json:"results"`
		TTL     int                        `json:"ttl"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &provider); err != nil {
		t.Fatal(err)
	}
	want := []readmodel.Recommendation{{Pubkey: a, Rank: 0.7}, {Pubkey: b, Rank: 0.7}}
	if !slices.Equal(provider.Results, want) || provider.TTL < 1 || provider.TTL > 60 {
		t.Fatalf("incorrect global recommendations %+v", provider)
	}
	response = request(enabled, http.MethodGet, native+"?limit=2", "", http.StatusOK)
	var nativeResult readmodel.Recommendations
	if err := json.Unmarshal(response.Body.Bytes(), &nativeResult); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(nativeResult.Items, want) || nativeResult.PublishedAt == nil || nativeResult.RunID == 0 {
		t.Fatalf("native recommendations differ: %+v", nativeResult)
	}
	exec("UPDATE trust_runs SET finished_at=now()-interval '2 hours'")
	request(enabled, http.MethodPost, ore, "{}", http.StatusServiceUnavailable)
}
