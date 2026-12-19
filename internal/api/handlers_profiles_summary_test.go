package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	storeread "github.com/nostrmash/nostrmash/internal/store/read"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestGetProfilePublicSummary_ReturnsProductShapedPayload(t *testing.T) {
	handlers := mustNewHandlers(t, fakeEventReader{
		getProfileByPubkey: func(context.Context, string) (store.ProfileProjection, error) {
			return store.ProfileProjection{
				Pubkey:            "pk_1",
				MetadataEventID:   "evt_meta_1",
				MetadataCreatedAt: 123,
				ProfileJSON:       json.RawMessage(`{"name":"alice"}`),
			}, nil
		},
		getProfilePublicStatsByPubkey: func(context.Context, string) (store.ProfilePublicStatsProjection, error) {
			recent := int64(456)
			return store.ProfilePublicStatsProjection{
				Pubkey:           "pk_1",
				FollowerCount:    10,
				FollowingCount:   7,
				NoteCount:        40,
				ReplyCount:       8,
				RecentActivityAt: &recent,
			}, nil
		},
	}, 10)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/users/{pubkey}/summary", handlers.GetProfilePublicSummary)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/users/pk_1/summary", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("unexpected status: got %d want %d", rec.Code, http.StatusOK)
	}
	var payload profilePublicSummaryResponse
	if err := json.NewDecoder(rec.Body).Decode(&payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if payload.Pubkey != "pk_1" || payload.MetadataEventID != "evt_meta_1" || payload.MetadataCreatedAt != 123 {
		t.Fatalf("unexpected summary profile envelope: %#v", payload)
	}
	if payload.GraphCoverage != nil {
		t.Fatal("legacy projection produced attested graph coverage")
	}
	if payload.Stats.FollowerCount != 10 || payload.Stats.FollowingCount != 7 || payload.Stats.NoteCount != 40 || payload.Stats.ReplyCount != 8 {
		t.Fatalf("unexpected summary stats: %#v", payload.Stats)
	}
	if payload.Stats.RecentActivityAt == nil || *payload.Stats.RecentActivityAt != 456 {
		t.Fatalf("unexpected recent activity: %#v", payload.Stats.RecentActivityAt)
	}
	if payload.Hero.DisplayName != "alice" || payload.Hero.Handle != "alice" {
		t.Fatalf("unexpected hero identity fields: %#v", payload.Hero)
	}
	if payload.Hero.Counters.NoteCount != 40 || payload.Hero.Counters.ReplyCount != 8 {
		t.Fatalf("unexpected hero counters: %#v", payload.Hero.Counters)
	}
	if payload.Hero.Metadata.NpubOrPubkey.Raw != "pk_1" {
		t.Fatalf("unexpected hero metadata strip: %#v", payload.Hero.Metadata)
	}
	if len(payload.Hero.Actions) != 3 {
		t.Fatalf("unexpected hero actions: %#v", payload.Hero.Actions)
	}
	if len(payload.RecentNotes) != 0 {
		t.Fatalf("expected no recent notes fallback, got %#v", payload.RecentNotes)
	}
	if len(payload.RecentNotePreviews) != 0 {
		t.Fatalf("expected no recent note previews fallback, got %#v", payload.RecentNotePreviews)
	}
	if len(payload.RelatedDiscovery.RelatedProfiles) != 0 || payload.RelatedDiscovery.RisingProfiles == nil || len(payload.RelatedDiscovery.RisingProfiles) != 0 {
		t.Fatalf("expected empty related discovery, got %#v", payload.RelatedDiscovery)
	}
	if payload.IdentityDetails.Title == "" || len(payload.IdentityDetails.Fields) == 0 {
		t.Fatalf("expected identity details module, got %#v", payload.IdentityDetails)
	}
}

func TestProfileSummaryReportsGraphCoverageIndependentOfEnrichment(t *testing.T) {
	coverage := readmodel.GraphCoverage{Version: 1, ScopeID: "covered-sources", MeasurementGeneration: 3,
		Direction: "incoming", Coverage: "partial", Measurement: "observed_subset", Continuity: "break"}
	handlers := mustNewHandlers(t, fakeEventReader{
		getProfileByPubkey: func(context.Context, string) (store.ProfileProjection, error) {
			return store.ProfileProjection{
				Pubkey: "pk_1", ProfileJSON: json.RawMessage(`{"name":"alice"}`),
			}, nil
		},
		getProfilePublicStatsByPubkey: func(context.Context, string) (store.ProfilePublicStatsProjection, error) {
			return store.ProfilePublicStatsProjection{
				Pubkey: "pk_1", Availability: readmodel.ProfileStatsReady, FollowerCount: 24, GraphCoverage: &coverage,
			}, nil
		},
		getRelatedProfilesFn: func(context.Context, string, int) ([]storeread.RelatedProfile, error) {
			return nil, nil
		},
		getRisingProfilesFn: func(context.Context, time.Duration, int, int) ([]storeread.TrendingProfile, error) {
			return nil, nil
		},
	}, 10)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/users/{pubkey}/summary", handlers.GetProfilePublicSummary)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/users/pk_1/summary?include_recent_notes=false", nil))
	var payload struct {
		Stats    profileSummaryStatsResponse `json:"stats"`
		Coverage *readmodel.GraphCoverage    `json:"graph_coverage"`
		Partial  bool                        `json:"partial"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if rec.Code != http.StatusOK || payload.Partial || payload.Coverage == nil || *payload.Coverage != coverage ||
		payload.Stats.FollowerCount != 24 || payload.Stats.Availability != readmodel.ProfileStatsReady {
		t.Fatalf("scope and enrichment were conflated or count changed: %+v", payload)
	}
}

func TestGetProfilePublicSummary_MissingProfileReturnsNotFound(t *testing.T) {
	handlers := mustNewHandlers(t, fakeEventReader{
		getProfileByPubkey: func(context.Context, string) (store.ProfileProjection, error) {
			return store.ProfileProjection{}, store.ErrNotFound
		},
	}, 10)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/users/{pubkey}/summary", handlers.GetProfilePublicSummary)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/users/missing/summary", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unexpected status: got %d want %d", rec.Code, http.StatusNotFound)
	}
}

func TestGetProfilePublicSummary_IncludesRecentAndDiscoverySections(t *testing.T) {
	noteReads, risingReads := 0, 0
	handlers := mustNewHandlers(t, fakeEventReader{
		getProfileByPubkey: func(context.Context, string) (store.ProfileProjection, error) {
			return store.ProfileProjection{
				Pubkey:            "pk_target",
				MetadataEventID:   "evt_meta_target",
				MetadataCreatedAt: 321,
				ProfileJSON:       json.RawMessage(`{"name":"target","display_name":"Target User","about":"Long bio goes here","website":"https://target.example","lud16":"target@ln.example"}`),
			}, nil
		},
		getProfilePublicStatsByPubkey: func(context.Context, string) (store.ProfilePublicStatsProjection, error) {
			return store.ProfilePublicStatsProjection{
				Pubkey:         "pk_target",
				FollowerCount:  12,
				FollowingCount: 13,
				NoteCount:      55,
				ReplyCount:     9,
			}, nil
		},
		getAuthorEventsFn: func(context.Context, string, int) ([]json.RawMessage, error) {
			noteReads++
			return []json.RawMessage{
				json.RawMessage(`{"id":"note_1","pubkey":"pk_target","content":"hello world"}`),
			}, nil
		},
		getRelatedProfilesFn: func(context.Context, string, int) ([]storeread.RelatedProfile, error) {
			return []storeread.RelatedProfile{
				{Pubkey: "pk_related", Score: 99, Reasons: []string{"topic_overlap"}},
			}, nil
		},
		getRisingProfilesFn: func(context.Context, time.Duration, int, int) ([]storeread.TrendingProfile, error) {
			risingReads++
			return []storeread.TrendingProfile{
				{Pubkey: "pk_rising", Score: 88},
			}, nil
		},
		getProfilesByBatch: func(context.Context, []string) (map[string]store.ProfileProjection, error) {
			return map[string]store.ProfileProjection{
				"pk_related": {Pubkey: "pk_related", ProfileJSON: json.RawMessage(`{"name":"related-user"}`)},
				"pk_rising":  {Pubkey: "pk_rising", ProfileJSON: json.RawMessage(`{"display_name":"Rising User"}`)},
			}, nil
		},
	}, 10)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/users/{pubkey}/summary", handlers.GetProfilePublicSummary)

	req := httptest.NewRequest(http.MethodGet, "/api/v1/users/pk_target/summary", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("unexpected status: got %d want %d", rec.Code, http.StatusOK)
	}
	initialBody := append([]byte(nil), rec.Body.Bytes()...)
	var payload profilePublicSummaryResponse
	if err := json.NewDecoder(rec.Body).Decode(&payload); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(payload.RecentNotes) != 1 {
		t.Fatalf("expected recent notes to be present, got %#v", payload.RecentNotes)
	}
	if len(payload.RecentNotePreviews) != 1 {
		t.Fatalf("expected recent note previews to be present, got %#v", payload.RecentNotePreviews)
	}
	if payload.RecentNotePreviews[0]["event_id"] != "note_1" {
		t.Fatalf("unexpected recent note preview payload: %#v", payload.RecentNotePreviews[0])
	}
	if len(payload.RelatedDiscovery.RelatedProfiles) != 1 || len(payload.RelatedDiscovery.RisingProfiles) != 1 {
		t.Fatalf("expected related discovery sections, got %#v", payload.RelatedDiscovery)
	}
	if payload.Hero.DisplayName != "Target User" || payload.Hero.Bio == "" {
		t.Fatalf("unexpected hero content: %#v", payload.Hero)
	}
	if payload.Hero.Metadata.Website == nil || payload.Hero.Metadata.LUD16 == nil {
		t.Fatalf("expected hero metadata website/lud16, got %#v", payload.Hero.Metadata)
	}
	if noteReads == 0 {
		t.Fatal("default profile must fetch recent notes")
	}
	readsBeforeCompact := noteReads
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/users/pk_target/summary?include_recent_notes=false", nil))
	var compact, full map[string]any
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &compact) != nil {
		t.Fatalf("invalid compact response: %s", rec.Body.String())
	}
	if _, ok := compact["recent_notes"]; ok {
		t.Fatal("compact summary returned notes")
	}
	if _, ok := compact["recent_note_previews"]; ok || noteReads != readsBeforeCompact {
		t.Fatal("compact summary loaded notes or returned previews")
	}
	if err := json.Unmarshal(initialBody, &full); err != nil {
		t.Fatal(err)
	}
	delete(full, "recent_notes")
	delete(full, "recent_note_previews")
	if !reflect.DeepEqual(full, compact) {
		t.Fatal("compact summary changed the other sections")
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/users/pk_target/summary?include_recent_notes=invalid", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid flag: status %d", rec.Code)
	}
	readsBeforeRisingOptOut := risingReads
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/users/pk_target/summary?include_rising_profiles=false&include_recent_notes=false", nil))
	var lean map[string]any
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &lean) != nil {
		t.Fatalf("invalid lean response: %s", rec.Body.String())
	}
	delete(compact["related_discovery"].(map[string]any), "rising_profiles")
	if readsBeforeRisingOptOut == 0 || risingReads != readsBeforeRisingOptOut || !reflect.DeepEqual(compact, lean) {
		t.Fatal("rising opt-out must skip the read and preserve every other field")
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/users/pk_target/summary?include_rising_profiles=invalid", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid rising flag: status %d", rec.Code)
	}

}

func TestProfileDisplayProjection(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "profile display"), "profile_display")
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	h := Handlers{pool: pool}
	d := h.profileDisplay(ctx, "author")
	if d == nil || string(d.Identity) != "null" || len(d.Badges) == 0 || len(d.Status) == 0 || len(d.Engagement) == 0 {
		t.Fatalf("complete empty profile sections: %+v", d)
	}
	_, err := pool.Exec(ctx, `
		INSERT INTO user_status_latest (pubkey, d_tag, content) VALUES ('author','','online');
		INSERT INTO profile_fields (pubkey, nip05_domain, derivation_version) VALUES ('author','example.com',1);
		INSERT INTO author_engagement_stats (pubkey, window_days, post_count, engagement_received) VALUES ('author',7,2,3);
		INSERT INTO profile_badges_latest (pubkey, accepted) VALUES ('author','["badge"]');
	`)
	if err != nil {
		t.Fatal(err)
	}
	d = h.profileDisplay(ctx, "author")
	if d == nil {
		t.Fatal("missing display")
	}
	for _, c := range []struct {
		raw  json.RawMessage
		key  string
		want any
	}{
		{d.Identity, "active_statuses", float64(1)}, {d.Identity, "nip05_domain", "example.com"},
		{d.Status, "statuses", []any{map[string]any{"d_tag": "", "content": "online", "link": "", "expires_at": nil}}},
		{d.Badges, "accepted", []any{"badge"}}, {d.Engagement, "windows", []any{map[string]any{"window": "7d", "engagement_rate_per_post": 1.5}}},
	} {
		var m map[string]any
		if err := json.Unmarshal(c.raw, &m); err != nil || !reflect.DeepEqual(m[c.key], c.want) {
			t.Fatalf("%s: %s (%v)", c.key, c.raw, err)
		}
	}
	if _, err := pool.Exec(ctx, `INSERT INTO user_status_latest(pubkey,d_tag) VALUES ('author','extra')`); err != nil {
		t.Fatal(err)
	}
	d = h.profileDisplay(ctx, "author")
	if d == nil || d.Status != nil || d.Identity == nil {
		t.Fatal("ambiguous status should fall back independently")
	}
}

func TestSummaryReportCountUsesCurrentTargetRows(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "report summaries"), "report_summary")
	derivationbootstrap.MustMigrate(t, ctx, pool, "test")
	h := Handlers{pool: pool}
	check := func(tag string, want int64) {
		t.Helper()
		before := time.Now().UTC()
		result := h.summaryReportCount(ctx, tag, "target")
		if result == nil || result.Count != want || result.CheckedAt.Before(before) || result.CheckedAt.After(time.Now()) {
			t.Fatalf("report count for %s: got %+v, want %d", tag, result, want)
		}
	}
	check("e", 0)
	if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) SELECT id,'reporter',1,1984,'sig','','{}' FROM unnest(ARRAY['first','second','third']) AS ids(id)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO report_targets(report_event_id,tag_name,target_value,reporter_pubkey,report_type,created_at,derivation_version) VALUES
 ('first','p','target','user','spam',1,1),('second','p','target','user','spam',2,1),('third','e','target','user','spam',3,1)`); err != nil {
		t.Fatal(err)
	}
	check("p", 2)
	check("e", 1)
	if _, err := pool.Exec(ctx, `DELETE FROM report_targets WHERE tag_name='p'`); err != nil {
		t.Fatal(err)
	}
	check("p", 0)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if h.summaryReportCount(canceled, "e", "target") != nil {
		t.Fatal("failed count reported as authoritative")
	}
}
