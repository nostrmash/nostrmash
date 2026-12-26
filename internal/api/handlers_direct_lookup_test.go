package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestDirectLookupDistinguishesUnavailableFromMiss(t *testing.T) {
	for _, outcome := range []struct {
		name      string
		err       error
		result    string
		temporary bool
	}{
		{name: "relay miss", result: "relay_miss"},
		{name: "busy", err: readmodel.ErrFallbackLookupBusy, result: "busy", temporary: true},
		{name: "timeout", err: errors.Join(readmodel.ErrFallbackLookupIncomplete, context.DeadlineExceeded), result: "timeout", temporary: true},
	} {
		t.Run(outcome.name, func(t *testing.T) {
			reader := fakeEventReader{
				getEventRawByIDFn: func(context.Context, string) (json.RawMessage, error) {
					return nil, store.ErrNotFound
				},
				getEventWithProvFn: func(context.Context, string) (store.EventWithProvenance, error) {
					return store.EventWithProvenance{}, store.ErrNotFound
				},
				getProfileByPubkey: func(context.Context, string) (store.ProfileProjection, error) {
					return store.ProfileProjection{}, store.ErrNotFound
				},
			}
			handlers := mustNewHandlersWithOptions(t, reader, HandlersOptions{
				MaxBatchSize: 10,
				QueryOptions: query.ServiceOptions{
					FallbackReader: query.AdaptFallbackReader(apiFakeFallbackReader{
						fetchEventsByIDsFn: func(context.Context, []string) (map[string]json.RawMessage, error) {
							return nil, outcome.err
						},
						fetchProfilesByPubkeysFn: func(context.Context, []string) (map[string]readmodel.ObservedProfile, error) {
							return nil, outcome.err
						},
					}),
				},
			})
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/v1/events/{id}", handlers.GetEventByID)
			mux.HandleFunc("GET /api/v1/notes/{event_id}/summary", handlers.GetNoteSummary)
			mux.HandleFunc("GET /api/v1/profiles/{pubkey}", handlers.GetProfileByPubkey)
			mux.HandleFunc("GET /api/v1/users/{pubkey}/summary", handlers.GetProfilePublicSummary)
			for _, route := range []struct{ path, surface string }{
				{"/api/v1/events/missing", "event_by_id"},
				{"/api/v1/notes/missing/summary", "note_summary"},
				{"/api/v1/profiles/missing", "profile_by_pubkey"},
				{"/api/v1/users/missing/summary", "profile_summary"},
			} {
				t.Run(route.surface, func(t *testing.T) {
					for _, suffix := range []string{"", "?lookup_status=explicit"} {
						req := httptest.NewRequest(http.MethodGet, route.path+suffix, nil)
						req.Header.Set("User-Agent", "curl/test")
						if suffix != "" {
							req.Header.Set("X-NostrMash-Client", "web")
						}
						rec := httptest.NewRecorder()
						mux.ServeHTTP(rec, req)
						wantStatus, wantCode := http.StatusNotFound, "not_found"
						if outcome.temporary && suffix != "" {
							wantStatus, wantCode = http.StatusServiceUnavailable, "lookup_unavailable"
						}
						var body apiErrorEnvelope
						if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
							t.Fatal(err)
						}
						if rec.Code != wantStatus || body.Error.Code != wantCode {
							t.Fatalf("got %d %q, want %d %q", rec.Code, body.Error.Code, wantStatus, wantCode)
						}
						if got := rec.Header().Get("Cache-Control") == "no-store"; got != outcome.temporary {
							t.Errorf("no-store = %t, want %t", got, outcome.temporary)
						}
					}
					scrape := httptest.NewRecorder()
					metrics.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
					for _, caller := range []string{"http_client", "nostrmash_web"} {
						series := `nostrmash_direct_lookup_outcomes_total{caller="` + caller + `",result="` + outcome.result + `",surface="` + route.surface + `"}`
						if !strings.Contains(scrape.Body.String(), series) {
							t.Errorf("missing series %s", series)
						}
					}
				})
			}
		})
	}
}

func TestProfileSummaryEvidencePreservesTheWireContract(t *testing.T) {
	const key = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for _, tc := range []struct {
		name         string
		mode         string
		explicit     bool
		fetchErr     error
		statsMiss    bool
		wantStatus   int
		wantEvidence string
	}{
		{"completed explicit", "open", true, readmodel.ErrProfileLookupCompletedMiss, false, 404, "completed-profile"},
		{"legacy", "open", false, nil, false, 404, ""},
		{"incomplete", "open", true, readmodel.ErrFallbackLookupIncomplete, false, 503, ""},
		{"summary projection only", "open", true, nil, true, 404, ""},
		{"unconfirmed absence", "open", true, nil, false, 404, ""},
		{"policy-filtered completed lookup", "prefer_trusted", true, readmodel.ErrProfileLookupCompletedMiss, false, 404, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := fakeEventReader{
				getProfileByPubkey: func(context.Context, string) (store.ProfileProjection, error) {
					if tc.statsMiss {
						return store.ProfileProjection{Pubkey: key, ProfileJSON: json.RawMessage(`{"name":"visible"}`)}, nil
					}
					return store.ProfileProjection{}, store.ErrNotFound
				},
				getProfilePublicStatsByPubkey: func(context.Context, string) (store.ProfilePublicStatsProjection, error) {
					return store.ProfilePublicStatsProjection{}, store.ErrNotFound
				},
			}
			h := mustNewHandlersWithOptions(t, reader, HandlersOptions{QueryOptions: query.ServiceOptions{
				FallbackFetchTrustMode: tc.mode,
				FallbackReader: query.AdaptFallbackReader(apiFakeFallbackReader{
					fetchProfilesByPubkeysFn: func(ctx context.Context, _ []string) (map[string]readmodel.ObservedProfile, error) {
						if readmodel.WantsProfileMissEvidence(ctx) != tc.explicit {
							t.Fatal("summary evidence was requested for the wrong caller")
						}
						return nil, tc.fetchErr
					},
				}),
			}})
			req := httptest.NewRequest(http.MethodGet, "/api/v1/users/"+key+"/summary", nil)
			req.SetPathValue("pubkey", key)
			if tc.explicit {
				req.URL.RawQuery = "lookup_status=explicit"
			}
			rec := httptest.NewRecorder()
			h.GetProfilePublicSummary(rec, req)
			if rec.Code != tc.wantStatus || rec.Header().Get("X-NostrMash-Lookup-Evidence") != tc.wantEvidence {
				t.Fatalf("got %d %v %s", rec.Code, rec.Header(), rec.Body.String())
			}
			if tc.wantEvidence != "" && (rec.Header().Get("Cache-Control") != "no-store" ||
				!strings.Contains(rec.Body.String(), `"code":"not_found"`)) {
				t.Fatalf("changed summary 404 contract: %v %s", rec.Header(), rec.Body.String())
			}
		})
	}
}
