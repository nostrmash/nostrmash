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
 "github.com/nostrmash/nostrmash/internal/store/qualification"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

const audienceFixtureHubDegree = 42000

func TestVersionedAudienceContract(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "audience"), "audience")
	if err := dbmigrate.MigrateMatching(ctx, pool, "observed-only", func(name string) bool { return name < "000173_" }); err != nil {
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
		VALUES ('test-list', $1, 100, 3, '', '', '{"tags":[]}')
	`, zero)
	exec(`
		INSERT INTO replaceable_state (pubkey, kind, event_id, created_at, derivation_version)
		VALUES ($1, 3, 'test-list', 100, 1)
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
		SELECT $3, lpad(to_hex(n), 64, '0'), 'test-list', 100, 1 FROM generate_series(1, $4::integer) n
	`, target, []string{target, follower, "malformed"}, hub, audienceFixtureHubDegree)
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

	server := func(enabled, qualified bool) http.Handler {
		t.Helper()
		h, err := api.NewHandlersWithOptions(pgStore, api.HandlersOptions{
			Pool: pool, OpenRankingMaxScoreAge: time.Hour, AudienceEnabled: enabled, AudienceQualified: qualified,
		})
		if err != nil {
			t.Fatal(err)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("GET /api/v1/profiles/{pubkey}/audience", h.GetAudience)
		registerDeclaredRoutes(mux, http.NewServeMux(), openRankingRoutes(h, false))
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
	type oreAudience struct {
		Followers          *int64 `json:"followers"`
		Follows            *int64 `json:"follows"`
		QualifiedFollowers *int64 `json:"qualified_followers"`
		TTL                int    `json:"ttl"`
	}
	oreStats := func(s http.Handler, pubkey string) oreAudience {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, api.OpenRankingStatsPath, strings.NewReader(fmt.Sprintf(`{"pubkey":%q}`, pubkey)))
		req.Header.Set("Content-Type", "application/json")
		s.ServeHTTP(rec, req)
		var payload oreAudience
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); rec.Code != http.StatusOK || err != nil {
			t.Fatalf("Open Ranking %s returned %d: %s (%v)", pubkey, rec.Code, rec.Body.String(), err)
		}
		return payload
	}

	disabled := server(false, false)
	native(disabled, target, http.StatusNotFound)
	if count := oreStats(disabled, target).Followers; count != nil {
		t.Fatal("inactive feature changed the ORE stats response")
	}
	enabled := server(true, false)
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
			if count := oreStats(enabled, test.key).Followers; count == nil || *count != test.count {
				t.Fatalf("provider count differs from native count: %v", count)
			}
		} else if got.Observed.Count != nil {
			t.Fatalf("unavailable count was returned: %+v", got.Observed)
		}
	}
	if result := native(enabled, zero, http.StatusOK); result.Follows == nil || *result.Follows != 0 {
		t.Fatalf("known empty outgoing list omitted: %+v", result)
	}
	if count := oreStats(enabled, zero).Follows; count == nil || *count != 0 {
		t.Fatalf("provider omitted known empty follows: %v", count)
	}
	exec(`
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		VALUES ('raw-ahead', $1, 101, 3, '', '', '{"tags":[]}')
	`, zero)
	if result := native(enabled, zero, http.StatusOK); result.Follows != nil || result.Observed.Status != readmodel.AudienceReady {
		t.Fatalf("raw winner lag should withhold only following: %+v", result)
	}
	if count := oreStats(enabled, zero).Follows; count != nil {
		t.Fatalf("provider leaked outgoing value during projection lag: %v", count)
	}
	if count := oreStats(enabled, hub).Followers; count != nil {
		t.Fatal("provider returned a truncated hub count")
	}
	exec("SELECT enroll_observed_follower_certificate($1)", hub)
	if result := native(enabled, hub, http.StatusOK); result.Observed.Status != readmodel.AudiencePending {
		t.Fatalf("enrolled hub status: %+v", result.Observed)
	}
	exec(`
		INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
		SELECT 'hub-list-' || follower_pubkey, follower_pubkey, 100, 3, '', '',
			jsonb_build_object('tags', jsonb_build_array(jsonb_build_array('p', $1::text)))
		FROM follower_edges WHERE followed_pubkey = $1
	`, hub)
	exec(`
		INSERT INTO replaceable_state (pubkey, kind, event_id, created_at, derivation_version)
		SELECT pubkey, kind, id, created_at, 1 FROM events WHERE id LIKE 'hub-list-%';
	`)
	exec(`
		INSERT INTO contact_lists_latest (pubkey, event_id, created_at, contacts_json, derivation_version)
		SELECT pubkey, id, created_at, jsonb_build_array($1::text), 1 FROM events WHERE id LIKE 'hub-list-%'
	`, hub)
	exec("UPDATE follower_edges SET source_event_id='hub-list-' || follower_pubkey WHERE followed_pubkey=$1", hub)
	var certification string
	if err := pool.QueryRow(ctx, "SELECT certify_observed_follower_count($1, 4096)", hub).
		Scan(&certification); err != nil || certification != "edge_budget" {
		t.Fatalf("restricted hub certification = %q, %v", certification, err)
	}
	if count := oreStats(enabled, hub).Followers; count != nil {
		t.Fatal("provider exposed a count after certification exhausted its edge budget")
	}
	if err := pool.QueryRow(ctx, "SELECT certify_observed_follower_count($1, $2)", hub, audienceFixtureHubDegree).
		Scan(&certification); err != nil || certification != "ready" {
		t.Fatalf("hub certification = %q, %v", certification, err)
	}
	if result := native(enabled, hub, http.StatusOK); result.Observed.Count == nil || *result.Observed.Count != audienceFixtureHubDegree {
		t.Fatalf("native certified hub: %+v", result.Observed)
	}
	if count := oreStats(enabled, hub).Followers; count == nil || *count != audienceFixtureHubDegree {
		t.Fatalf("provider did not return the certified hub total: %v", count)
	}
	qualifiedEnabled := server(true, true)
 if fallback:=native(qualifiedEnabled,hub,http.StatusOK);fallback.Observed.Count==nil || *fallback.Observed.Count!=audienceFixtureHubDegree || fallback.Qualified.Status!=readmodel.AudienceUnavailable {
  t.Fatalf("unmigrated qualification must not suppress observed: %+v",fallback)
 }
 if err:=dbmigrate.Migrate(ctx,pool,"qualified");err!=nil{t.Fatal(err)}
 exec("INSERT INTO trust_seeds(pubkey) VALUES ($1)",follower)
	exec(`
		UPDATE qualified_audience_publication
		SET phase='ready', generation=71, policy='local-qualified-genuine-v1', snapshot_at=now(),electorate_at=now(),moderation_revision=(select revision from qualified_audience_moderation),
			published_at=now(), expires_at=now() + interval '30 seconds';
		INSERT INTO qualified_audience_count_seal (generation) VALUES (71);
	`)
	exec("INSERT INTO qualified_audience_counts VALUES ($1, 2000)", hub)
	if shadow:=native(qualifiedEnabled,hub,http.StatusOK);shadow.Qualified.Count!=nil || shadow.Qualified.Status!=readmodel.AudienceUnavailable {
  t.Fatalf("shadow was publicly readable: %+v",shadow)
 }
 exec("UPDATE qualified_audience_publication SET policy="+qualification.ScopeSQL)
 if empty:=native(qualifiedEnabled,zero,http.StatusOK);empty.Qualified.Count==nil || *empty.Qualified.Count!=0 {
  t.Fatalf("known qualified zero missing: %+v",empty)
 }
 exec("INSERT INTO qualified_audience_dirty_targets(pubkey) VALUES ($1)",hub)
 if dirty:=native(qualifiedEnabled,hub,http.StatusOK);dirty.Qualified.Count!=nil || dirty.Qualified.Status!=readmodel.AudiencePending {t.Fatalf("dirty count exposed: %+v",dirty)}
 exec("DELETE FROM qualified_audience_dirty_targets")
 exec("INSERT INTO trust_seeds(pubkey) VALUES ($1)",target)
 if changed:=native(qualifiedEnabled,hub,http.StatusOK);changed.Qualified.Count!=nil {t.Fatalf("outdated electorate exposed: %+v",changed)}
 exec("DELETE FROM trust_seeds WHERE pubkey=$1",target)
 got := native(qualifiedEnabled, hub, http.StatusOK)
	if got.Qualified.Status != readmodel.AudienceReady || got.Qualified.Count == nil || *got.Qualified.Count != 2000 ||
		got.Qualified.Generation == nil || *got.Qualified.Generation != 71 || got.Qualified.ExpiresAt == nil {
		t.Fatalf("qualified generation unavailable: %+v", got.Qualified)
	}
	if stats := oreStats(qualifiedEnabled, hub); stats.QualifiedFollowers == nil || *stats.QualifiedFollowers != 2000 || stats.TTL >= 30 {
		t.Fatalf("missing qualified stats or freshness bound: %+v", stats)
	}
	if stats := oreStats(enabled, hub); stats.QualifiedFollowers != nil {
		t.Fatalf("shadow generation exposed by default: %+v", stats)
	}
	exec("UPDATE qualified_audience_counts SET follower_count=$2 WHERE pubkey=$1", hub,audienceFixtureHubDegree+1)
	got = native(qualifiedEnabled, hub, http.StatusOK)
	if got.Qualified.Status != readmodel.AudienceUnavailable || got.Qualified.Count != nil ||
		got.Observed.Count == nil || *got.Observed.Count != audienceFixtureHubDegree {
		t.Fatalf("inconsistent qualified generation affected observed: %+v", got)
	}
	exec("UPDATE qualified_audience_publication SET phase='draining'")
	got = native(qualifiedEnabled, hub, http.StatusOK)
	if got.Observed.Status != readmodel.AudienceReady || got.Qualified.Status != readmodel.AudiencePending || got.Qualified.Count != nil {
		t.Fatalf("partial qualified generation was reported as ready: %+v", got)
	}
	exec("UPDATE qualified_audience_publication SET expires_at=now()")
	if if shadow:=native(qualifiedEnabled,hub,http.StatusOK);shadow.Qualified.Count!=nil || shadow.Qualified.Status!=readmodel.AudienceUnavailable {
  t.Fatalf("shadow was publicly readable: %+v",shadow)
 }
 exec("UPDATE qualified_audience_publication SET policy="+qualification.ScopeSQL)
 if empty:=native(qualifiedEnabled,zero,http.StatusOK);empty.Qualified.Count==nil || *empty.Qualified.Count!=0 {
  t.Fatalf("known qualified zero missing: %+v",empty)
 }
 exec("INSERT INTO qualified_audience_dirty_targets(pubkey) VALUES ($1)",hub)
 if dirty:=native(qualifiedEnabled,hub,http.StatusOK);dirty.Qualified.Count!=nil || dirty.Qualified.Status!=readmodel.AudiencePending {t.Fatalf("dirty count exposed: %+v",dirty)}
 exec("DELETE FROM qualified_audience_dirty_targets")
 exec("INSERT INTO trust_seeds(pubkey) VALUES ($1)",target)
 if changed:=native(qualifiedEnabled,hub,http.StatusOK);changed.Qualified.Count!=nil {t.Fatalf("outdated electorate exposed: %+v",changed)}
 exec("DELETE FROM trust_seeds WHERE pubkey=$1",target)
 got := native(qualifiedEnabled, hub, http.StatusOK); got.Qualified.Status != readmodel.AudienceStale || got.Qualified.Count != nil {
		t.Fatalf("expired qualified generation was reported as ready: %+v", got)
	}
	native(enabled, "bad", http.StatusBadRequest)
}
