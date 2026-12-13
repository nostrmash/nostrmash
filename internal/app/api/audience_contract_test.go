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
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestVersionedAudienceContract(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "audience"), "audience")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	target, zero, unknown, hub := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64)
	follower := strings.Repeat("e", 64)
	exec(`
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		VALUES ('test-list', $1, 100, 3, '', '', '{}')
	`, zero)
	exec(`
		INSERT INTO contact_lists_latest (pubkey, event_id, created_at, derivation_version)
		VALUES ($1, 'test-list', 100, 1)
	`, zero)
	exec(`
		INSERT INTO follower_edges (followed_pubkey, follower_pubkey, source_event_id,
			contact_list_created_at, derivation_version)
		SELECT $1, follower, 'test-list', 100, 1 FROM unnest($2::text[]) follower
		UNION ALL
		SELECT $3, lpad(to_hex(n), 64, '0'), 'test-list', 100, 1 FROM generate_series(1, 6000) n
	`, target, []string{target, follower, "malformed"}, hub)
	exec(`
		WITH publication AS (
			INSERT INTO trust_runs (derivation_name, target_version, status, finished_at)
			VALUES ('test', 1, 'succeeded', now()) RETURNING id
		)
		INSERT INTO trust_scores_global (pubkey, score, rank, run_id, derivation_name, target_version)
		SELECT pubkey, 0.125, idx, id, 'test', 1 FROM publication
		CROSS JOIN unnest($1::text[]) WITH ORDINALITY AS keys(pubkey, idx)
	`, []string{target, zero, hub})

	pgStore := store.NewPostgresStore(pool)
	if err := pgStore.RefreshTrustPubkeysLatest(ctx); err != nil {
		t.Fatal(err)
	}

	server := func(enabled bool) http.Handler {
		t.Helper()
		h, err := api.NewHandlersWithOptions(pgStore, api.HandlersOptions{
			Pool: pool, OpenRankingMaxScoreAge: time.Hour, AudienceEnabled: enabled,
		})
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("GET /api/v1/profiles/{pubkey}/audience", h.GetAudience)
		registerDeclaredRoutes(mux, http.NewServeMux(), openRankingRoutes(h, api.OpenRankingExtensions{}))
		return mux
	}
	native := func(s http.Handler, pubkey string, status int) readmodel.Audience {
		t.Helper()
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/profiles/"+pubkey+"/audience", nil))
		if rec.Code != status {
			t.Fatalf("native audience %s returned %d: %s", pubkey, rec.Code, rec.Body.String())
		}
		var payload readmodel.Audience
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		return payload
	}
	oreFollowers := func(s http.Handler, pubkey string) *int64 {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, api.OpenRankingStatsPath, strings.NewReader(fmt.Sprintf(`{"pubkey":%q}`, pubkey)))
		req.Header.Set("Content-Type", "application/json")
		s.ServeHTTP(rec, req)
		var payload struct {
			Followers *int64 `json:"followers"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); rec.Code != http.StatusOK || err != nil {
			t.Fatalf("Open Ranking %s returned %d: %s (%v)", pubkey, rec.Code, rec.Body.String(), err)
		}
		return payload.Followers
	}

	disabled := server(false)
	native(disabled, target, http.StatusNotFound)
	if count := oreFollowers(disabled, target); count != nil {
		t.Fatal("inactive feature changed the ORE stats response")
	}
	enabled := server(true)
	for _, test := range []struct {
		key    string
		status readmodel.AudienceStatus
		count  int64
	}{
		{target, readmodel.AudienceReady, 1},
		{zero, readmodel.AudienceReady, 0},
		{unknown, readmodel.AudienceUnknown, 0},
		{hub, readmodel.AudienceUnavailable, 0},
	} {
		got := native(enabled, test.key, http.StatusOK)
		if got.Version != readmodel.AudienceVersion || got.Observed.Status != test.status ||
			got.Qualified.Status != readmodel.AudienceUnknown || got.Qualified.Count != nil {
			t.Fatalf("incorrect independent availability: %+v", got)
		}
		if test.status == readmodel.AudienceReady {
			if got.Observed.Count == nil || *got.Observed.Count != test.count ||
				got.Observed.ObservedAt == nil || got.Observed.ComputedAt == nil {
				t.Fatalf("invalid ready count: %+v", got.Observed)
			}
			if count := oreFollowers(enabled, test.key); count == nil || *count != test.count {
				t.Fatalf("provider count differs from native count: %v", count)
			}
		} else if got.Observed.Count != nil {
			t.Fatalf("unavailable count was returned: %+v", got.Observed)
		}
	}
	if count := oreFollowers(enabled, hub); count != nil {
		t.Fatal("provider returned a truncated hub count")
	}
	native(enabled, "bad", http.StatusBadRequest)
}
