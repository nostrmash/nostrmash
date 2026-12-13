package appapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/api"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/openapitest"
)

// The mandatory endpoints follow Open Ranking draft revision 337721ce.
func TestOpenRankingProviderContract(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "Open Ranking"), "openranking")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	pgStore := store.NewPostgresStore(pool)
	handlers, err := api.NewHandlersWithOptions(pgStore, api.HandlersOptions{
		Pool: pool, OpenRankingMaxScoreAge: 3 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	registerDeclaredRoutes(mux, http.NewServeMux(), openRankingRoutes(handlers, api.OpenRankingExtensions{}))
	server := api.WithOpenRankingHTTP(api.WithDBAcquireBudget(pool, mux), api.OpenRankingExtensions{})
	doc := openapitest.Document(t)
	request := func(method, path, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		if rec.Code != status || rec.Header().Get("Access-Control-Allow-Origin") != "*" ||
			rec.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("%s %s: got %d %v %s, want %d with JSON and CORS", method, path, rec.Code, rec.Header(), rec.Body.String(), status)
		}
		if status == http.StatusOK && method != http.MethodOptions {
			var payload map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
				t.Fatal(err)
			}
			openapitest.ValidateResponse(t, doc, strings.ToLower(method), path, payload)
		}
		if status >= 400 && rec.Header().Get("X-Reason") == "" {
			t.Fatalf("%s %s: missing X-Reason for HTTP %d", method, path, status)
		}
		return rec
	}
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	scoreKey := strings.Repeat("a", 64)
	tiedKey := strings.Repeat("b", 64)
	knownUnscored := strings.Repeat("c", 64)
	unknown := strings.Repeat("d", 64)
	statsBody := fmt.Sprintf(`{"pubkey":%q,"pov":%q}`, scoreKey, unknown)

	capabilities := request(http.MethodGet, api.OpenRankingCapabilitiesPath, "", http.StatusOK)
	var advertised map[string][]struct{ ID string }
	if err := json.Unmarshal(capabilities.Body.Bytes(), &advertised); err != nil {
		t.Fatal(err)
	}
	if len(advertised) != 2 || len(advertised[api.OpenRankingStatsPath]) != 1 ||
		len(advertised[api.OpenRankingRankPath]) != 1 ||
		advertised[api.OpenRankingStatsPath][0].ID != "nostrmash-trust-v1" ||
		advertised[api.OpenRankingRankPath][0].ID != "nostrmash-trust-v1" {
		t.Fatalf("unexpected capabilities: %v", advertised)
	}
	for _, path := range []string{api.OpenRankingCapabilitiesPath, api.OpenRankingStatsPath, api.OpenRankingRankPath} {
		preflight := request(http.MethodOptions, path, "", http.StatusOK)
		if !strings.Contains(preflight.Header().Get("Access-Control-Allow-Methods"), "OPTIONS") ||
			!strings.Contains(preflight.Header().Get("Access-Control-Allow-Headers"), "Content-Type") {
			t.Fatalf("incomplete preflight on %s: %v", path, preflight.Header())
		}
	}

	request(http.MethodPost, api.OpenRankingStatsPath, statsBody, http.StatusServiceUnavailable)
	var runID int64
	err = pool.QueryRow(ctx, `
		INSERT INTO trust_runs (derivation_name, target_version, status)
		VALUES ('test', 1, 'running') RETURNING id
	`).Scan(&runID)
	if err != nil {
		t.Fatal(err)
	}
	pending := request(http.MethodPost, api.OpenRankingStatsPath, statsBody, http.StatusAccepted)
	if pending.Header().Get("Retry-After") != "60" {
		t.Fatalf("unexpected retry time: %v", pending.Header())
	}
	exec(`UPDATE trust_runs SET status = 'succeeded', finished_at = now() WHERE id = $1`, runID)
	exec(`
		INSERT INTO trust_scores_global (pubkey, score, rank, run_id, derivation_name, target_version)
		VALUES ($1, 0.125, 1, $3, 'test', 1), ($2, 0.125, 2, $3, 'test', 1)
	`, scoreKey, tiedKey, runID)
	exec(`INSERT INTO trust_graph_snapshot (pubkey, min_hops) VALUES ($1, 1)`, knownUnscored)
	if err := pgStore.RefreshTrustPubkeysLatest(ctx); err != nil {
		t.Fatal(err)
	}

	type result struct {
		Pubkey string
		Rank   float64
	}
	assertTTL := func(rec *httptest.ResponseRecorder, max int) {
		t.Helper()
		var result struct{ TTL int }
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || result.TTL < 1 || result.TTL > max {
			t.Fatalf("expected TTL in [1,%d], got %d: %v", max, result.TTL, err)
		}
		if rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("body TTL must not enable an HTTP cache")
		}
	}
	native, err := pgStore.GetTrustScore(ctx, scoreKey)
	if err != nil {
		t.Fatal(err)
	}
	stats := request(http.MethodPost, api.OpenRankingStatsPath, statsBody, http.StatusOK)
	assertTTL(stats, 60)
	var profile result
	if err := json.Unmarshal(stats.Body.Bytes(), &profile); err != nil || profile != (result{scoreKey, native.Score}) {
		t.Fatalf("stats result %+v, native score %+v, decode error %v", profile, native, err)
	}
	unscored := request(http.MethodPost, api.OpenRankingStatsPath, fmt.Sprintf(`{"pubkey":%q}`, knownUnscored), http.StatusOK)
	if err := json.Unmarshal(unscored.Body.Bytes(), &profile); err != nil || profile != (result{knownUnscored, 0}) {
		t.Fatalf("unscored profile = %+v, decode error %v", profile, err)
	}
	request(http.MethodPost, api.OpenRankingStatsPath, fmt.Sprintf(`{"pubkey":%q}`, unknown), http.StatusNotFound)

	rank := func(body string) []result {
		t.Helper()
		rec := request(http.MethodPost, api.OpenRankingRankPath, body, http.StatusOK)
		assertTTL(rec, 60)
		var payload struct{ Results []result }
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		return payload.Results
	}
	batchBody := fmt.Sprintf(`{"pubkeys":[%q,%q,%q,%q,%q],"algorithm":"nostrmash-trust-v1"`, unknown, tiedKey, scoreKey, knownUnscored, scoreKey)
	order := []result{{scoreKey, native.Score}, {scoreKey, native.Score}, {tiedKey, native.Score}, {knownUnscored, 0}, {unknown, 0}}
	for _, test := range []struct {
		suffix string
		want   []result
	}{
		{`}`, order},
		{`,"limit":3}`, order[:3]},
		{`,"limit":1000}`, order},
	} {
		if got := rank(batchBody + test.suffix); !reflect.DeepEqual(got, test.want) {
			t.Fatalf("rank with %s: got %+v, want %+v", test.suffix, got, test.want)
		}
	}
	// Generate a maximum-size batch of distinct keys so the store must look up
	// all 1,000 in one query, even though their scores are all absent.
	maxKeys := make([]string, 1000)
	for i := range maxKeys {
		maxKeys[i] = fmt.Sprintf("%064x", i+1)
	}
	body, err := json.Marshal(map[string][]string{"pubkeys": maxKeys})
	if err != nil {
		t.Fatal(err)
	}
	if results := rank(string(body)); len(results) != 1000 || results[0] != (result{maxKeys[0], 0}) {
		t.Fatalf("unexpected maximum-size batch, length %d", len(results))
	}

	smokeNpubWorldClient(t, server, scoreKey, "scores")

	exec(`UPDATE trust_runs SET finished_at = now() - interval '3 hours' + interval '30 seconds' WHERE id = $1`, runID)
	assertTTL(request(http.MethodPost, api.OpenRankingStatsPath, statsBody, http.StatusOK), 30)
	assertTTL(request(http.MethodPost, api.OpenRankingRankPath, batchBody+"}", http.StatusOK), 30)
	exec(`INSERT INTO trust_runs (derivation_name, target_version, status) VALUES ('test', 1, 'failed')`)
	request(http.MethodPost, api.OpenRankingStatsPath, statsBody, http.StatusOK)
	exec(`UPDATE trust_runs SET finished_at = now() - interval '4 hours' WHERE id = $1`, runID)
	if err := pgStore.RefreshTrustPubkeysLatest(ctx); err != nil {
		t.Fatal(err)
	}
	stale := request(http.MethodPost, api.OpenRankingRankPath, batchBody+"}", http.StatusServiceUnavailable)
	if stale.Header().Get("Retry-After") == "" || !strings.Contains(stale.Body.String(), `"ranking_stale"`) {
		t.Fatalf("unexpected stale response: %v %s", stale.Header(), stale.Body.String())
	}
}
