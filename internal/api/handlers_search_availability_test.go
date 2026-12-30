package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestExactSearchAvailability(t *testing.T) {
	const key = "f6e7657f7c0c6b03d4de2f2648c64d13f53cf9ce9e840ff6f3f4f85f8b5c5f55"
	for _, tc := range []struct {
		name                            string
		event, profile                  error
		hit, restricted, secondMiss     bool
		wantNoteError, wantProfileError bool
	}{
		{name: "capacity", event: readmodel.ErrFallbackLookupBusy, profile: readmodel.ErrFallbackLookupBusy, wantNoteError: true, wantProfileError: true},
		{name: "incomplete", event: readmodel.ErrFallbackLookupIncomplete, wantNoteError: true},
		{name: "diagnostic sanitized", profile: errors.New("private upstream failure"), wantProfileError: true},
		{name: "partial", hit: true, profile: context.DeadlineExceeded, wantProfileError: true},
		{name: "completed negative"},
		{name: "withheld", event: readmodel.ErrEventWithheld},
		{name: "later completed miss", event: readmodel.ErrFallbackLookupBusy, profile: readmodel.ErrFallbackLookupBusy, secondMiss: true},
		{name: "restricted", restricted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var events, profiles int
			mode := "open"
			allowDirect := !tc.restricted
			if tc.restricted {
				mode = "trusted_only"
			}
			wantCalls := 1
			if tc.secondMiss {
				wantCalls = 2
			}
			check := func(ctx context.Context, entity string) {
				if !readmodel.FallbackSurfaceFrom(ctx).Optional() || readmodel.DirectLookupCaller(ctx, entity) != "" {
					t.Error("changed search admission")
				}
			}
			h := mustNewHandlersWithOptions(t, fakeEventReader{
				getEventRawByIDFn: func(context.Context, string) (json.RawMessage, error) { return nil, store.ErrNotFound },
				getProfileByPubkey: func(context.Context, string) (store.ProfileProjection, error) {
					return store.ProfileProjection{}, store.ErrNotFound
				},
			}, HandlersOptions{MaxBatchSize: 10, QueryOptions: query.ServiceOptions{
				FallbackFetchAllowDirectLookup: &allowDirect, FallbackFetchTrustMode: mode, FallbackFetchMaxAttempts: wantCalls,
				FallbackReader: query.AdaptFallbackReader(apiFakeFallbackReader{
					fetchEventsByIDsFn: func(ctx context.Context, ids []string) (map[string]json.RawMessage, error) {
						check(ctx, "event")
						events++
						if tc.hit {
							return map[string]json.RawMessage{key: json.RawMessage(`{"id":"` + key + `","kind":1}`)}, nil
						}
						if events > 1 {
							return nil, nil
						}
						return nil, tc.event
					},
					fetchProfilesByPubkeysFn: func(ctx context.Context, keys []string) (map[string]readmodel.ObservedProfile, error) {
						check(ctx, "profile")
						profiles++
						if profiles > 1 {
							return nil, nil
						}
						return nil, tc.profile
					},
				}),
			}})
			rec := httptest.NewRecorder()
			h.Search(rec, httptest.NewRequest(http.MethodGet, "/api/v1/search?q="+key+"&include=suggest", nil))
			var body struct {
				Events, Profiles []json.RawMessage
				Errors           map[string]string `json:"surface_errors"`
				Engine           string            `json:"search_engine"`
			}
			if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &body) != nil || strings.Contains(rec.Body.String(), "private upstream") {
				t.Fatalf("invalid or unsafe response %d", rec.Code)
			}
			if tc.restricted {
				wantCalls = 0
			}
			if events != wantCalls || profiles != wantCalls || (len(body.Events) > 0) != tc.hit || len(body.Profiles) != 0 {
				t.Fatalf("calls=%d/%d hits=%d/%d", events, profiles, len(body.Events), len(body.Profiles))
			}
			for k, want := range map[string]bool{"notes": tc.wantNoteError, "profiles": tc.wantProfileError} {
				if v, ok := body.Errors[k]; ok != want || ok && v != "lookup_unavailable" {
					t.Errorf("%s flag = %q, want unavailable %v", k, v, want)
				}
			}
			if tc.wantNoteError || tc.wantProfileError {
				if body.Engine != "degraded" || rec.Header().Get("Cache-Control") != "no-store" {
					t.Errorf("wrong degradation or cache policy")
				}
			}
		})
	}
}
