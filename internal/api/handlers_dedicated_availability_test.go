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

func TestDedicatedSearchAvailability(t *testing.T) {
	const key = "f6e7657f7c0c6b03d4de2f2648c64d13f53cf9ce9e840ff6f3f4f85f8b5c5f55"
	for _, section := range []string{"notes", "profiles"} {
		for _, tc := range []struct {
			name                                              string
			err                                               error
			restricted, filtered, repeat, ranked, unavailable bool
		}{
			{name: "capacity", err: readmodel.ErrFallbackLookupBusy, unavailable: true},
			{name: "incomplete", err: readmodel.ErrFallbackLookupIncomplete, unavailable: true},
			{name: "sanitized", err: errors.New("private upstream address"), unavailable: true},
			{name: "timeout", err: context.DeadlineExceeded, unavailable: true},
			{name: "completed negative"},
			{name: "later completed", err: readmodel.ErrFallbackLookupBusy, repeat: true},
			{name: "filtered with direct allowed", err: readmodel.ErrFallbackLookupBusy, filtered: true},
			{name: "withdrawn", err: readmodel.ErrEventWithheld},
			{name: "restricted", err: readmodel.ErrFallbackLookupBusy, restricted: true},
			{name: "keep ranked", err: readmodel.ErrFallbackLookupBusy, ranked: true, unavailable: true},
		} {
			if tc.ranked && section != "profiles" || errors.Is(tc.err, readmodel.ErrEventWithheld) && section != "notes" {
				continue
			}
			t.Run(section+"/"+tc.name, func(t *testing.T) {
				allowed := !tc.restricted
				mode := "open"
				if tc.restricted || tc.filtered {
					mode = "trusted_only"
				}
				attempts := 1
				if tc.repeat {
					attempts = 2
				}
				calls := 0
				fallback := func(ctx context.Context, surface readmodel.FallbackSurface, entity string) error {
					calls++
					if readmodel.FallbackSurfaceFrom(ctx) != surface || !surface.Optional() || readmodel.DirectLookupCaller(ctx, entity) != "" {
						t.Error("lost dedicated search classification")
					}
					if readmodel.WantsExactSearchStatus(ctx) == tc.filtered {
						t.Error("unexpected disclosure scope")
					}
					if calls > 1 {
						return nil
					}
					return tc.err
				}
				h := mustNewHandlersWithOptions(t, fakeEventReader{
					getEventRawByIDFn: func(context.Context, string) (json.RawMessage, error) { return nil, store.ErrNotFound },
					getProfileByPubkey: func(context.Context, string) (store.ProfileProjection, error) {
						return store.ProfileProjection{}, store.ErrNotFound
					},
					searchProfilesWithOptionsFn: func(context.Context, string, string, int, int) ([]store.ProfileProjection, error) {
						if tc.ranked {
							return []store.ProfileProjection{{Pubkey: strings.Repeat("a", 64), ProfileJSON: json.RawMessage(`{"name":"related"}`)}}, nil
						}
						return nil, nil
					},
				}, HandlersOptions{MaxBatchSize: 10, QueryOptions: query.ServiceOptions{
					FallbackFetchAllowDirectLookup: &allowed, FallbackFetchTrustMode: mode, FallbackFetchMaxAttempts: attempts,
					FallbackReader: query.AdaptFallbackReader(apiFakeFallbackReader{
						fetchEventsByIDsFn: func(ctx context.Context, _ []string) (map[string]json.RawMessage, error) {
							return nil, fallback(ctx, readmodel.FallbackSearchNotes, "event")
						},
						fetchProfilesByPubkeysFn: func(ctx context.Context, _ []string) (map[string]readmodel.ObservedProfile, error) {
							return nil, fallback(ctx, readmodel.FallbackSearchProfiles, "profile")
						},
					}),
				}})
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodGet, "/api/v1/search/"+section+"?q="+key, nil)
				if section == "notes" {
					h.SearchNotes(rec, req)
				} else {
					h.SearchProfiles(rec, req)
				}
				var body struct {
					Notes, Profiles []json.RawMessage
					Errors          map[string]string `json:"surface_errors"`
				}
				if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &body) != nil || strings.Contains(rec.Body.String(), "private upstream") {
					t.Fatalf("incorrect or unsafe response %d", rec.Code)
				}
				if tc.restricted {
					attempts = 0
				}
				wantRows := 0
				if tc.ranked {
					wantRows = 1
				}
				if attempts != calls || len(body.Notes) != 0 || len(body.Profiles) != wantRows {
					t.Fatalf("attempts=%d, rows=%d/%d", calls, len(body.Notes), len(body.Profiles))
				}
				if tc.unavailable {
					if len(body.Errors) != 1 || body.Errors[section] != "lookup_unavailable" || rec.Header().Get("Cache-Control") != "no-store" {
						t.Errorf("error %q, cache %q", body.Errors[section], rec.Header().Get("Cache-Control"))
					}
				} else if len(body.Errors) > 0 || rec.Header().Get("Cache-Control") != "" {
					t.Error("incorrect temporary response")
				}
			})
		}
	}
}
