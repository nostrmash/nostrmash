package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestNativeRankedFollowersExactLocalTopPage(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "native ranked followers"), "nativerankedfollowers")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	pg := store.NewPostgresStore(pool)
	opts := HandlersOptions{Pool: pool, OpenRankingMaxScoreAge: time.Minute}
	disabled, err := NewHandlersWithOptions(pg, opts)
	if err != nil {
		t.Fatal(err)
	}
	opts.RankedFollowersEnabled = true
	enabled, err := NewHandlersWithOptions(pg, opts)
	if err != nil {
		t.Fatal(err)
	}
	target, hub := strings.Repeat("a", 64), strings.Repeat("b", 64)
	first, next, unranked := strings.Repeat("c", 64), strings.Repeat("d", 64), strings.Repeat("e", 64)
	route := func(h Handlers, key, query string, status int, reason string) *httptest.ResponseRecorder {
		t.Helper()
		mux := http.NewServeMux()
		mux.Handle("GET /api/v1/users/{pubkey}/ranked-followers", http.HandlerFunc(h.GetRankedFollowers))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/users/"+key+"/ranked-followers"+query, nil))
		if rec.Code != status || rec.Header().Get("Cache-Control") != "no-store" || reason != "" && !strings.Contains(rec.Body.String(), reason) {
			t.Fatalf("unexpected status/diagnostic %d %v %s", rec.Code, rec.Header(), rec.Body.String())
		}
		return rec
	}
	route(disabled, target, "", http.StatusNotImplemented, "feature_unavailable")
	route(enabled, target, "?cursor=old", http.StatusBadRequest, "invalid_request")
	route(enabled, "invalid", "", http.StatusBadRequest, "invalid_request")
	route(enabled, target, "", http.StatusServiceUnavailable, "ranking_unavailable")

	var run int64
	if err := pool.QueryRow(ctx, "INSERT INTO trust_runs(derivation_name,target_version,status,finished_at) VALUES('fixture',1,'succeeded',now()) RETURNING id").Scan(&run); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO trust_scores_global(pubkey,score,rank,run_id,derivation_name,target_version)
		VALUES($1,0.2,1,$3,'fixture',1),($2,0.2,2,$3,'fixture',1)
	`, first, next, run); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES('fixture',$1,100,3,'','','{}')", first); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT $1,candidate,'fixture',100,1 FROM unnest($2::text[]) candidate
		UNION ALL SELECT $3,lpad(to_hex(i),64,'0'),'fixture',100,1 FROM generate_series(1,2050) i
		UNION ALL SELECT $3,$4,'fixture',100,1
	`, target, []string{first, next, unranked, target}, hub, first); err != nil {
		t.Fatal(err)
	}
	rec := route(enabled, target, "?limit=3", http.StatusOK, "")
	var out struct {
		Items    []rankedFollowerItem `json:"items"`
		Result   string               `json:"result"`
		Coverage string               `json:"coverage"`
		Total    *int64               `json:"total"`
		Run      int64                `json:"score_run_id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Items) != 3 || out.Coverage != "locally_indexed" || out.Result != "exact_top_k" || out.Total == nil || *out.Total != 3 || out.Run != run ||
		out.Items[0].Pubkey != first || out.Items[1].Pubkey != next || out.Items[2].Pubkey != unranked || out.Items[2].Ranked || out.Items[2].Score != 0 {
		t.Fatalf("unexpected top page %+v", out)
	}
	hubResponse := route(enabled, hub, "?limit=1", http.StatusOK, first)
	if strings.Contains(hubResponse.Body.String(), `"total"`) {
		t.Fatal("hub response claimed an exact audience total")
	}
	route(enabled, hub, "?limit=2", http.StatusServiceUnavailable, "ranked_followers_over_budget")
	if _, err := pool.Exec(ctx, "UPDATE trust_runs SET finished_at=now()-interval '2 minutes' WHERE id=$1", run); err != nil {
		t.Fatal(err)
	}
	route(enabled, target, "", http.StatusServiceUnavailable, "ranking_unavailable")
	if got := classifyPublicEndpoint(fmt.Sprintf("/api/v1/users/%s/ranked-followers", target)); got != publicEndpointClassDiscovery {
		t.Fatalf("ranked follower admission class %q", got)
	}
}
