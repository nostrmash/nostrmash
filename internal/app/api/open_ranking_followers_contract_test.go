package appapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/api"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/openapitest"
)

func TestOpenRankingFollowersProviderContract(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "Open Ranking followers"), "openrankingfollowers")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	pgStore := store.NewPostgresStore(pool)
	extensions := api.OpenRankingExtensions{Followers: true}
	handlers, err := api.NewHandlersWithOptions(pgStore, api.HandlersOptions{
		Pool: pool, OpenRankingMaxScoreAge: 3 * time.Hour, OpenRankingExtensions: extensions,
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	registerDeclaredRoutes(mux, http.NewServeMux(), openRankingRoutes(handlers, extensions))
	server := api.WithOpenRankingHTTP(api.WithDBAcquireBudget(pool, mux), extensions)
	doc := openapitest.Document(t)
	request := func(method, path, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, req)
		if rec.Code != status || rec.Header().Get("Access-Control-Allow-Origin") != "*" {
			t.Fatalf("%s %s got %d: %s", method, path, rec.Code, rec.Body.String())
		}
		if status == http.StatusOK && method != http.MethodOptions {
			var payload map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
				t.Fatal(err)
			}
			openapitest.ValidateResponse(t, doc, strings.ToLower(method), path, payload)
		}
		return rec
	}
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	a, b, c := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	target, hub, unknown := strings.Repeat("d", 64), strings.Repeat("e", 64), strings.Repeat("f", 64)
	call := func(key string, limit int, status int) *httptest.ResponseRecorder {
		t.Helper()
		return request(http.MethodPost, api.OpenRankingFollowersPath, fmt.Sprintf(`{"pubkey":%q,"limit":%d}`, key, limit), status)
	}
	if caps := request(http.MethodGet, api.OpenRankingCapabilitiesPath, "", http.StatusOK); !strings.Contains(caps.Body.String(), `"/followers"`) {
		t.Fatalf("followers capability missing: %s", caps.Body.String())
	}
	request(http.MethodOptions, api.OpenRankingFollowersPath, "", http.StatusOK)
	call(target, 20, http.StatusServiceUnavailable)
	call(target, 101, http.StatusUnprocessableEntity)
	var runID int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO trust_runs (derivation_name, target_version, status) VALUES ('test',1,'running') RETURNING id
	`).Scan(&runID); err != nil {
		t.Fatal(err)
	}
	if pending := call(target, 20, http.StatusAccepted); pending.Header().Get("Retry-After") == "" {
		t.Fatal("pending publication omits Retry-After")
	}
	exec("UPDATE trust_runs SET status='succeeded', finished_at=now() WHERE id=$1", runID)
	exec(`
		INSERT INTO trust_scores_global (pubkey, score, rank, run_id, derivation_name, target_version)
		VALUES ($1, 0.5, 1, $3, 'test', 1), ($2, 0.5, 2, $3, 'test', 1)
	`, a, b, runID)
	if err := pgStore.RefreshTrustPubkeysLatest(ctx); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO events (id, pubkey, kind, created_at, sig, content, raw_json)
	      VALUES ('fixture-list', $1, 3, 0, '', '', '{}')`, a)
	for _, follower := range []string{b, a, c, target} {
		exec(`INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at, derivation_version)
		      VALUES ($1,$2,'fixture-list',0,1)`, target, follower)
	}
	exec(`INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at, derivation_version)
	      SELECT $1, lpad(to_hex(i),64,'0'), 'fixture-list', 0, 1 FROM generate_series(1, 2050) i`, hub)
	exec(`INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id, contact_list_created_at, derivation_version)
	      VALUES ($1,$2,'fixture-list',0,1)`, hub, a)

	var payload struct {
		Results []struct {
			Pubkey string
			Rank   float64
		}
		Total *int64
		TTL   int
	}
	rec := call(target, 20, http.StatusOK)
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil || len(payload.Results) != 3 ||
		payload.Total == nil || *payload.Total != 3 || payload.TTL < 1 ||
		payload.Results[0].Pubkey != a || payload.Results[1].Pubkey != b || payload.Results[2].Pubkey != c ||
		payload.Results[0].Rank != 0.5 || payload.Results[2].Rank != 0 {
		t.Fatalf("unexpected ranked audience: %s: %v", rec.Body.String(), err)
	}
	if empty := call(a, 20, http.StatusOK); !strings.Contains(empty.Body.String(), `"total":0`) {
		t.Fatalf("known empty audience: %s", empty.Body.String())
	}
	call(unknown, 20, http.StatusNotFound)
	if top := call(hub, 1, http.StatusOK); strings.Contains(top.Body.String(), `"total"`) {
		t.Fatalf("unverified hub total: %s", top.Body.String())
	}
	if unavailable := call(hub, 2, http.StatusServiceUnavailable); !strings.Contains(unavailable.Body.String(), "ranked_followers_budget") {
		t.Fatalf("unexpected hub unavailable response: %s", unavailable.Body.String())
	}

	smokeNpubWorldClient(t, server, target, "followers")
	exec("UPDATE trust_runs SET finished_at=now()-interval '4 hours' WHERE id=$1", runID)
	call(target, 20, http.StatusServiceUnavailable)
}
