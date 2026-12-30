package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestSearchNotes_AdvancedSortWindowAndPagination(t *testing.T) {
	svc := mustNewService(t, fakeReader{})
	var called bool
	svc.reader = readerWithAdvancedSearch{
		Reader: svc.reader,
		searchNotesFn: func(_ context.Context, q string, sort string, window *time.Duration, language string, limit int, offset int) ([]json.RawMessage, error) {
			called = true
			if q != "nostr" || sort != "latest" {
				t.Fatalf("unexpected notes args: q=%q sort=%q", q, sort)
			}
			if window == nil || *window != 7*24*time.Hour {
				t.Fatalf("unexpected notes window: %#v", window)
			}
			if language != "en" {
				t.Fatalf("unexpected notes language: %q", language)
			}
			if limit != 3 || offset != 2 {
				t.Fatalf("unexpected notes pagination: limit=%d offset=%d", limit, offset)
			}
			return []json.RawMessage{json.RawMessage(`{"id":"note_1"}`)}, nil
		},
	}
	window := 7 * 24 * time.Hour
	out, err := svc.SearchNotes(context.Background(), NotesSearchParams{
		Query:    "nostr",
		Sort:     "latest",
		Window:   &window,
		Language: "en",
		Limit:    3,
		Offset:   2,
	})
	if err != nil {
		t.Fatalf("SearchNotes returned error: %v", err)
	}
	if !called {
		t.Fatal("expected advanced notes reader to be called")
	}
	if len(out) != 1 {
		t.Fatalf("unexpected notes output length: %d", len(out))
	}
}

func TestSearchNotes_RejectsInvalidLanguageFilter(t *testing.T) {
	svc := mustNewService(t, fakeReader{})
	_, err := svc.SearchNotes(context.Background(), NotesSearchParams{
		Query:    "nostr",
		Language: "en-US",
	})
	if err == nil {
		t.Fatal("expected error for invalid language filter")
	}
}

func TestSearchProfiles_AdvancedPagination(t *testing.T) {
	svc := mustNewService(t, fakeReader{})
	var called bool
	svc.reader = readerWithAdvancedSearch{
		Reader: svc.reader,
		searchProfilesFn: func(_ context.Context, q string, sort string, limit int, offset int) ([]Profile, error) {
			called = true
			if q != "alice" || sort != "relevant" {
				t.Fatalf("unexpected profiles args: q=%q sort=%q", q, sort)
			}
			if limit != 2 || offset != 5 {
				t.Fatalf("unexpected profiles pagination: limit=%d offset=%d", limit, offset)
			}
			return []Profile{{Pubkey: "pk_alice"}}, nil
		},
	}
	out, err := svc.SearchProfiles(context.Background(), ProfileSearchParams{
		Query:  "alice",
		Sort:   "relevant",
		Limit:  2,
		Offset: 5,
	})
	if err != nil {
		t.Fatalf("SearchProfiles returned error: %v", err)
	}
	if !called {
		t.Fatal("expected advanced profiles reader to be called")
	}
	if len(out) != 1 || out[0].Pubkey != "pk_alice" {
		t.Fatalf("unexpected profiles output: %#v", out)
	}
}

type diagnosticProfileSignalReader struct {
	Reader
	signals map[string]readmodel.ProfileSearchSignal
	loads   *int
}

func (r diagnosticProfileSignalReader) SearchProfileSignals(context.Context, []string) (map[string]readmodel.ProfileSearchSignal, error) {
	(*r.loads)++
	return r.signals, nil
}

func TestProfileSearchSignalUseIsIndependentOfDiagnosticsContext(t *testing.T) {
	const low, high = "low-audience", "high-audience"
	loads := 0
	svc := mustNewServiceWithOptions(t, fakeReader{}, ServiceOptions{
		MeilisearchSearcher: fakeMeiliSearcher{
			searchProfilesFn: func(context.Context, string, string, int, int) ([]Profile, error) {
				return []Profile{
					{Pubkey: low, ProfileJSON: json.RawMessage(`{"name":"Harbor Radio"}`)},
					{Pubkey: high, ProfileJSON: json.RawMessage(`{"name":"Harbor Radio"}`)},
				}, nil
			},
		},
	})
	svc.reader = diagnosticProfileSignalReader{
		Reader: svc.reader,
		loads:  &loads,
		signals: map[string]readmodel.ProfileSearchSignal{
			low:  {Pubkey: low, FollowerCount: 2},
			high: {Pubkey: high, FollowerCount: 2000},
		},
	}
	params := ProfileSearchParams{Query: "Harbor Radio", Limit: 1}

	// Native HTTP installs the bag before calling the shared page method.
	native, err := svc.SearchProfilesPage(WithSearchDiagnostics(t.Context()), params, false)
	if err != nil || len(native.Profiles) != 1 || native.Profiles[0].Pubkey != high {
		t.Fatalf("native search context: %+v, %v", native, err)
	}

	// Primal user search calls the shared query with the original context.
	// Its final follower-count sort receives only the rows selected here.
	primal, err := svc.SearchProfiles(t.Context(), params)
	if err != nil || len(primal) != 1 || primal[0].Pubkey != high {
		t.Fatalf("direct search context: %+v, %v", primal, err)
	}
	if loads != 2 {
		t.Fatalf("signal reads = %d, want one for each context", loads)
	}
}

func TestSearchProfiles_NormalizesAtPrefix(t *testing.T) {
	svc := mustNewService(t, fakeReader{})
	svc.reader = readerWithAdvancedSearch{
		Reader: svc.reader,
		searchProfilesFn: func(_ context.Context, q string, sort string, _ int, _ int) ([]Profile, error) {
			if q != "fiatjaf" || sort != "relevant" {
				t.Fatalf("unexpected normalized profile query: q=%q sort=%q", q, sort)
			}
			return []Profile{{Pubkey: "pk_fiatjaf"}}, nil
		},
	}
	out, err := svc.SearchProfiles(context.Background(), ProfileSearchParams{
		Query: "@fiatjaf",
		Sort:  "relevant",
		Limit: 1,
	})
	if err != nil {
		t.Fatalf("SearchProfiles returned error: %v", err)
	}
	if len(out) != 1 || out[0].Pubkey != "pk_fiatjaf" {
		t.Fatalf("unexpected normalized profile search output: %#v", out)
	}
}

func TestSearchProfiles_DirectIdentifierPromotesProfile(t *testing.T) {
	const pubkey = "f6e7657f7c0c6b03d4de2f2648c64d13f53cf9ce9e840ff6f3f4f85f8b5c5f55"
	npub := mustEncodeNpub(t, pubkey)
	svc := mustNewService(t, fakeReader{
		getProfileByPubkeyFn: func(_ context.Context, raw string) (store.ProfileProjection, error) {
			if raw != pubkey {
				t.Fatalf("unexpected direct profile lookup key: %q", raw)
			}
			return store.ProfileProjection{Pubkey: pubkey, ProfileJSON: json.RawMessage(`{"name":"fiatjaf"}`)}, nil
		},
	})
	var called bool
	svc.reader = readerWithAdvancedSearch{
		Reader: svc.reader,
		searchProfilesFn: func(_ context.Context, q string, _ string, _ int, _ int) ([]Profile, error) {
			called = true
			if q != pubkey {
				t.Fatalf("expected npub query normalized to hex pubkey, got %q", q)
			}
			return []Profile{}, nil
		},
	}
	out, err := svc.SearchProfiles(context.Background(), ProfileSearchParams{
		Query: npub,
		Sort:  "relevant",
		Limit: 3,
	})
	if err != nil {
		t.Fatalf("SearchProfiles returned error: %v", err)
	}
	if !called {
		t.Fatal("expected advanced profile search to be called")
	}
	if len(out) != 1 || out[0].Pubkey != pubkey {
		t.Fatalf("expected direct identifier match to be promoted, got %#v", out)
	}
}

func TestSearchHexIdentifierRelayFallback(t *testing.T) {
	const key = "f6e7657f7c0c6b03d4de2f2648c64d13f53cf9ce9e840ff6f3f4f85f8b5c5f55"
	for _, tc := range []struct {
		name                                         string
		localEvent, localProfile, includeSuggestions bool
		wantEventCalls, wantProfileCalls             int
	}{
		{"local event", true, false, true, 0, 0},
		{"local profile", false, true, true, 0, 0},
		{"remote event", false, false, false, 1, 0},
		{"remote bundle", false, false, true, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := json.RawMessage(`{"id":"` + key + `"}`)
			var eventCalls, profileCalls int
			svc := mustNewServiceWithOptions(t, fakeReader{
				getEventRawByIDFn: func(context.Context, string) (json.RawMessage, error) {
					if tc.localEvent {
						return raw, nil
					}
					return nil, store.ErrNotFound
				},
				getProfileByPubkeyFn: func(context.Context, string) (store.ProfileProjection, error) {
					if tc.localProfile {
						return store.ProfileProjection{Pubkey: key}, nil
					}
					return store.ProfileProjection{}, store.ErrNotFound
				},
			}, ServiceOptions{FallbackReader: fakeFallbackReader{
				fetchEventsByIDsFn: func(ctx context.Context, _ []string) (map[string]json.RawMessage, error) {
					if surface := readmodel.FallbackSurfaceFrom(ctx); surface != readmodel.FallbackSearch {
						t.Errorf("event lookup surface = %q, want search", surface)
					}
					eventCalls++
					return map[string]json.RawMessage{key: raw}, nil
				},
				fetchProfilesByPubkeysFn: func(ctx context.Context, _ []string) (map[string]readmodel.ObservedProfile, error) {
					if surface := readmodel.FallbackSurfaceFrom(ctx); surface != readmodel.FallbackSearch {
						t.Errorf("profile lookup surface = %q, want search", surface)
					}
					profileCalls++
					return map[string]readmodel.ObservedProfile{key: {Profile: readmodel.Profile{Pubkey: key}}}, nil
				},
			}})
			out, err := svc.SearchPrepared(context.Background(), GlobalSearchParams{Query: key, IncludeSuggestions: tc.includeSuggestions})
			if err != nil || eventCalls != tc.wantEventCalls || profileCalls != tc.wantProfileCalls ||
				(len(out.Events) > 0) != (tc.localEvent || eventCalls > 0) || (len(out.Profiles) > 0) != (tc.localProfile || profileCalls > 0) {
				t.Fatalf("fallback calls %d/%d, result %+v, error %v", eventCalls, profileCalls, out, err)
			}
		})
	}
}

func TestOverlappingSearchesOwnTheirHighlights(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	arrived := make(chan string, 2)
	release := make(chan struct{})
	svc := mustNewServiceWithOptions(t, fakeReader{}, ServiceOptions{MeilisearchSearcher: fakeMeiliSearcher{
		searchProfilesFn: func(ctx context.Context, term, sort string, limit, offset int) ([]Profile, error) {
			readmodel.RecordSearchHighlights(ctx, map[string]any{"profile-" + term: term})
			arrived <- term
			select {
			case <-release:
				return []Profile{{Pubkey: "profile-" + term}}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}})
	type response struct {
		term   string
		result SearchResult
		err    error
	}
	results := make(chan response, 2)
	for _, term := range []string{"alice", "bob"} {
		go func() {
			out, err := svc.Search(ctx, term, 3)
			results <- response{term, out, err}
		}()
	}
	for range 2 {
		select {
		case <-arrived:
		case <-ctx.Done():
			t.Fatal("searches did not overlap")
		}
	}
	close(release)
	for range 2 {
		r := <-results
		if r.err != nil || len(r.result.Highlights) != 1 || r.result.Highlights["profile-"+r.term] != r.term {
			t.Fatalf("search %s highlights %v, error %v", r.term, r.result.Highlights, r.err)
		}
	}
}

func TestSearchHexProfileReadErrorPreservesEventFallback(t *testing.T) {
	const key = "f6e7657f7c0c6b03d4de2f2648c64d13f53cf9ce9e840ff6f3f4f85f8b5c5f55"
	svc := mustNewServiceWithOptions(t, fakeReader{
		getProfileByPubkeyFn: func(context.Context, string) (store.ProfileProjection, error) {
			return store.ProfileProjection{}, fmt.Errorf("profile read failed")
		},
	}, ServiceOptions{FallbackReader: fakeFallbackReader{
		fetchEventsByIDsFn: func(context.Context, []string) (map[string]json.RawMessage, error) {
			return map[string]json.RawMessage{key: json.RawMessage(`{"kind":1}`)}, nil
		},
		fetchProfilesByPubkeysFn: func(context.Context, []string) (map[string]readmodel.ObservedProfile, error) {
			t.Error("profile read error triggered relay fallback")
			return nil, nil
		},
	}})
	ctx := WithSearchDiagnostics(context.Background())
	out, err := svc.SearchPrepared(ctx, GlobalSearchParams{Query: key, IncludeSuggestions: true})
	if err != nil || len(out.Events) != 1 || CurrentSearchDiagnostics(ctx).Profiles.Error == "" {
		t.Fatalf("expected event and a profile diagnostic, got %+v, %v", out, err)
	}
}

func TestSearchNotes_EmptyQueryReturnsEmpty(t *testing.T) {
	svc := mustNewService(t, fakeReader{})
	out, err := svc.SearchNotes(context.Background(), NotesSearchParams{
		Query: "   ",
	})
	if err != nil {
		t.Fatalf("SearchNotes returned error: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("expected empty result for empty query, got %d", len(out))
	}
}

func TestSearchProfiles_RejectsUnsupportedSort(t *testing.T) {
	svc := mustNewService(t, fakeReader{})
	_, err := svc.SearchProfiles(context.Background(), ProfileSearchParams{
		Query: "nostr",
		Sort:  "top",
	})
	if err == nil {
		t.Fatal("expected error for unsupported profile sort")
	}
}

func TestCombinedSearch_UsesSharedSearchMethods(t *testing.T) {
	svc := mustNewService(t, fakeReader{})
	eventsCalled := false
	profilesCalled := false
	svc.reader = readerWithSearchFallback{
		Reader: svc.reader,
		searchEventsFn: func(_ context.Context, q string, limit int) ([]json.RawMessage, error) {
			eventsCalled = true
			if q != "nostr" || limit != 1 {
				t.Fatalf("unexpected event search args: q=%q limit=%d", q, limit)
			}
			return []json.RawMessage{json.RawMessage(`{"id":"evt_1"}`)}, nil
		},
		searchProfilesFn: func(_ context.Context, q string, limit int) ([]Profile, error) {
			profilesCalled = true
			if q != "nostr" || limit != 1 {
				t.Fatalf("unexpected profile search args: q=%q limit=%d", q, limit)
			}
			return []Profile{{Pubkey: "pk_1"}}, nil
		},
	}
	out, err := svc.Search(context.Background(), "nostr", 1)
	if err != nil {
		t.Fatalf("Search returned error: %v", err)
	}
	if !eventsCalled || !profilesCalled {
		t.Fatalf("expected both search branches to run, events=%v profiles=%v", eventsCalled, profilesCalled)
	}
	if len(out.Events) != 1 || len(out.Profiles) != 1 {
		t.Fatalf("unexpected combined search output: %#v", out)
	}
}

func TestSearchSuggestions_UsesSuggestionsReader(t *testing.T) {
	svc := mustNewService(t, fakeReader{})
	var profilesCalled bool
	var hashtagsCalled bool
	svc.reader = readerWithSuggestionSearch{
		Reader: svc.reader,
		suggestProfilesFn: func(_ context.Context, q string, limit int) ([]Profile, error) {
			profilesCalled = true
			if q != "alice" || limit != 5 {
				t.Fatalf("unexpected profile suggestion args: q=%q limit=%d", q, limit)
			}
			return []Profile{{Pubkey: "pk_alice"}}, nil
		},
		suggestHashtagsFn: func(_ context.Context, q string, limit int) ([]HashtagSuggestion, error) {
			hashtagsCalled = true
			if q != "alice" || limit != 5 {
				t.Fatalf("unexpected hashtag suggestion args: q=%q limit=%d", q, limit)
			}
			return []HashtagSuggestion{{Hashtag: "alice", EventCount: 3, UniqueAuthors: 2}}, nil
		},
	}
	out, err := svc.SearchSuggestions(context.Background(), "alice", 5)
	if err != nil {
		t.Fatalf("SearchSuggestions returned error: %v", err)
	}
	if !profilesCalled || !hashtagsCalled {
		t.Fatalf("expected both suggestion branches to run, profiles=%v hashtags=%v", profilesCalled, hashtagsCalled)
	}
	if len(out.Profiles) != 1 || out.Profiles[0].Pubkey != "pk_alice" {
		t.Fatalf("unexpected profile suggestions: %#v", out.Profiles)
	}
	if len(out.Hashtags) != 1 || out.Hashtags[0].Hashtag != "alice" {
		t.Fatalf("unexpected hashtag suggestions: %#v", out.Hashtags)
	}
}

func TestSearchSuggestions_NormalizesNpubToHex(t *testing.T) {
	const pubkey = "f6e7657f7c0c6b03d4de2f2648c64d13f53cf9ce9e840ff6f3f4f85f8b5c5f55"
	npub := mustEncodeNpub(t, pubkey)
	svc := mustNewService(t, fakeReader{})
	svc.reader = readerWithSuggestionSearch{
		Reader: svc.reader,
		suggestProfilesFn: func(_ context.Context, q string, limit int) ([]Profile, error) {
			if q != pubkey || limit != 5 {
				t.Fatalf("unexpected profile suggestion query: q=%q limit=%d", q, limit)
			}
			return []Profile{{Pubkey: pubkey}}, nil
		},
		suggestHashtagsFn: func(_ context.Context, q string, limit int) ([]HashtagSuggestion, error) {
			if q != pubkey || limit != 5 {
				t.Fatalf("unexpected hashtag suggestion query: q=%q limit=%d", q, limit)
			}
			return []HashtagSuggestion{}, nil
		},
	}
	if _, err := svc.SearchSuggestions(context.Background(), npub, 5); err != nil {
		t.Fatalf("SearchSuggestions returned error: %v", err)
	}
}

func TestSearchSuggestions_EmptyQueryReturnsEmpty(t *testing.T) {
	svc := mustNewService(t, fakeReader{})
	out, err := svc.SearchSuggestions(context.Background(), "   ", 5)
	if err != nil {
		t.Fatalf("SearchSuggestions returned error: %v", err)
	}
	if len(out.Profiles) != 0 || len(out.Hashtags) != 0 {
		t.Fatalf("expected empty suggestions, got %#v", out)
	}
}

func TestSearchNotes_TrustModePreferTrustedBoostsAndPaginates(t *testing.T) {
	base := []json.RawMessage{
		mustRawEvent(t, "n1", "u1"),
		mustRawEvent(t, "n2", "u2"),
		mustRawEvent(t, "n3", "u3"),
		mustRawEvent(t, "n4", "u4"),
		mustRawEvent(t, "n5", "u5"),
	}
	var trustCalls int
	reader := readerWithAdvancedSearch{
		Reader: fakeReader{},
		searchNotesFn: func(_ context.Context, _ string, _ string, _ *time.Duration, _ string, limit int, offset int) ([]json.RawMessage, error) {
			if offset >= len(base) {
				return []json.RawMessage{}, nil
			}
			end := offset + limit
			if end > len(base) {
				end = len(base)
			}
			return base[offset:end], nil
		},
		getTrustQualificationsFn: func(_ context.Context, pubkeys []string, _ readmodel.TrustQualificationPolicy) (map[string]readmodel.TrustQualification, error) {
			trustCalls++
			out := map[string]readmodel.TrustQualification{}
			for _, pubkey := range pubkeys {
				out[pubkey] = readmodel.TrustQualification{Pubkey: pubkey, Trusted: pubkey == "u3" || pubkey == "u5"}
			}
			return out, nil
		},
	}
	svc := mustNewServiceWithOptions(t, reader, ServiceOptions{
		SearchRankingTrustMode: trustModePreferTrusted,
	})
	out, err := svc.SearchNotes(context.Background(), NotesSearchParams{
		Query:  "nostr",
		Sort:   "relevant",
		Limit:  2,
		Offset: 1,
	})
	if err != nil {
		t.Fatalf("SearchNotes returned error: %v", err)
	}
	if trustCalls == 0 {
		t.Fatalf("expected trust qualification to be used")
	}
	if len(out) != 2 {
		t.Fatalf("expected paginated notes, got %d", len(out))
	}
	if eventID(t, out[0]) != "n5" || eventID(t, out[1]) != "n1" {
		t.Fatalf("unexpected trust-ranked notes page: %#v", out)
	}
}

func TestSearchNotes_TrustModeTrustedOnlyCanReturnEmpty(t *testing.T) {
	reader := readerWithAdvancedSearch{
		Reader: fakeReader{},
		searchNotesFn: func(_ context.Context, _ string, _ string, _ *time.Duration, _ string, _ int, _ int) ([]json.RawMessage, error) {
			return []json.RawMessage{
				mustRawEvent(t, "n1", "u1"),
				mustRawEvent(t, "n2", "u2"),
			}, nil
		},
		getTrustQualificationsFn: func(_ context.Context, pubkeys []string, _ readmodel.TrustQualificationPolicy) (map[string]readmodel.TrustQualification, error) {
			out := map[string]readmodel.TrustQualification{}
			for _, pubkey := range pubkeys {
				out[pubkey] = readmodel.TrustQualification{Pubkey: pubkey, Trusted: false}
			}
			return out, nil
		},
	}
	svc := mustNewServiceWithOptions(t, reader, ServiceOptions{
		SearchRankingTrustMode: trustModeTrustedOnly,
	})
	out, err := svc.SearchNotes(context.Background(), NotesSearchParams{
		Query: "nostr",
		Sort:  "relevant",
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("SearchNotes returned error: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("expected empty trusted-only notes, got %#v", out)
	}
}

func TestSearchProfiles_TrustModePreferTrustedBoostsAndPaginates(t *testing.T) {
	base := []Profile{
		{Pubkey: "p1"},
		{Pubkey: "p2"},
		{Pubkey: "p3"},
		{Pubkey: "p4"},
	}
	reader := readerWithAdvancedSearch{
		Reader: fakeReader{},
		searchProfilesFn: func(_ context.Context, _ string, _ string, limit int, offset int) ([]Profile, error) {
			if offset >= len(base) {
				return []Profile{}, nil
			}
			end := offset + limit
			if end > len(base) {
				end = len(base)
			}
			return base[offset:end], nil
		},
		getTrustQualificationsFn: func(_ context.Context, pubkeys []string, _ readmodel.TrustQualificationPolicy) (map[string]readmodel.TrustQualification, error) {
			out := map[string]readmodel.TrustQualification{}
			for _, pubkey := range pubkeys {
				out[pubkey] = readmodel.TrustQualification{Pubkey: pubkey, Trusted: pubkey == "p3"}
			}
			return out, nil
		},
	}
	svc := mustNewServiceWithOptions(t, reader, ServiceOptions{
		SearchRankingTrustMode: trustModePreferTrusted,
	})
	out, err := svc.SearchProfiles(context.Background(), ProfileSearchParams{
		Query:  "alice",
		Sort:   "relevant",
		Limit:  2,
		Offset: 1,
	})
	if err != nil {
		t.Fatalf("SearchProfiles returned error: %v", err)
	}
	if len(out) != 2 || out[0].Pubkey != "p1" || out[1].Pubkey != "p2" {
		t.Fatalf("unexpected trust-ranked profiles page: %#v", out)
	}
}

func TestSearchProfiles_TrustModeTrustedOnlyFilters(t *testing.T) {
	reader := readerWithAdvancedSearch{
		Reader: fakeReader{},
		searchProfilesFn: func(_ context.Context, _ string, _ string, _ int, _ int) ([]Profile, error) {
			return []Profile{
				{Pubkey: "p1"},
				{Pubkey: "p2"},
				{Pubkey: "p3"},
			}, nil
		},
		getTrustQualificationsFn: func(_ context.Context, pubkeys []string, _ readmodel.TrustQualificationPolicy) (map[string]readmodel.TrustQualification, error) {
			out := map[string]readmodel.TrustQualification{}
			for _, pubkey := range pubkeys {
				out[pubkey] = readmodel.TrustQualification{Pubkey: pubkey, Trusted: pubkey == "p2"}
			}
			return out, nil
		},
	}
	svc := mustNewServiceWithOptions(t, reader, ServiceOptions{
		SearchRankingTrustMode: trustModeTrustedOnly,
	})
	out, err := svc.SearchProfiles(context.Background(), ProfileSearchParams{
		Query: "alice",
		Sort:  "relevant",
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("SearchProfiles returned error: %v", err)
	}
	if len(out) != 1 || out[0].Pubkey != "p2" {
		t.Fatalf("expected trusted-only profiles, got %#v", out)
	}
}

type readerWithAdvancedSearch struct {
	Reader
	searchNotesFn            func(context.Context, string, string, *time.Duration, string, int, int) ([]json.RawMessage, error)
	searchProfilesFn         func(context.Context, string, string, int, int) ([]Profile, error)
	getTrustQualificationsFn func(context.Context, []string, readmodel.TrustQualificationPolicy) (map[string]readmodel.TrustQualification, error)
	isTrustedAuthorFn        func(context.Context, string, readmodel.TrustQualificationPolicy) (bool, error)
}

func (r readerWithAdvancedSearch) SearchNotes(
	ctx context.Context,
	query string,
	sort string,
	window *time.Duration,
	language string,
	limit int,
	offset int,
) ([]json.RawMessage, error) {
	if r.searchNotesFn == nil {
		return nil, nil
	}
	return r.searchNotesFn(ctx, query, sort, window, language, limit, offset)
}

func (r readerWithAdvancedSearch) SearchProfilesWithOptions(
	ctx context.Context,
	query string,
	sort string,
	limit int,
	offset int,
) ([]Profile, error) {
	if r.searchProfilesFn == nil {
		return nil, nil
	}
	return r.searchProfilesFn(ctx, query, sort, limit, offset)
}

func (r readerWithAdvancedSearch) GetTrustQualifications(
	ctx context.Context,
	pubkeys []string,
	policy readmodel.TrustQualificationPolicy,
) (map[string]readmodel.TrustQualification, error) {
	if r.getTrustQualificationsFn == nil {
		return map[string]readmodel.TrustQualification{}, nil
	}
	return r.getTrustQualificationsFn(ctx, pubkeys, policy)
}

func (r readerWithAdvancedSearch) IsTrustedAuthor(
	ctx context.Context,
	pubkey string,
	policy readmodel.TrustQualificationPolicy,
) (bool, error) {
	if r.isTrustedAuthorFn == nil {
		return false, nil
	}
	return r.isTrustedAuthorFn(ctx, pubkey, policy)
}

type readerWithSearchFallback struct {
	Reader
	searchEventsFn   func(context.Context, string, int) ([]json.RawMessage, error)
	searchProfilesFn func(context.Context, string, int) ([]Profile, error)
}

func (r readerWithSearchFallback) SearchEventsByContent(ctx context.Context, query string, limit int) ([]json.RawMessage, error) {
	if r.searchEventsFn == nil {
		return r.Reader.SearchEventsByContent(ctx, query, limit)
	}
	return r.searchEventsFn(ctx, query, limit)
}

func (r readerWithSearchFallback) SearchProfiles(ctx context.Context, query string, limit int) ([]Profile, error) {
	if r.searchProfilesFn == nil {
		return r.Reader.SearchProfiles(ctx, query, limit)
	}
	return r.searchProfilesFn(ctx, query, limit)
}

type readerWithSuggestionSearch struct {
	Reader
	suggestProfilesFn func(context.Context, string, int) ([]Profile, error)
	suggestHashtagsFn func(context.Context, string, int) ([]HashtagSuggestion, error)
}

func (r readerWithSuggestionSearch) SuggestProfiles(ctx context.Context, query string, limit int) ([]Profile, error) {
	if r.suggestProfilesFn == nil {
		return nil, nil
	}
	return r.suggestProfilesFn(ctx, query, limit)
}

func (r readerWithSuggestionSearch) SuggestHashtags(ctx context.Context, query string, limit int) ([]HashtagSuggestion, error) {
	if r.suggestHashtagsFn == nil {
		return nil, nil
	}
	return r.suggestHashtagsFn(ctx, query, limit)
}

func (r readerWithSuggestionSearch) SearchProfilesWithOptions(ctx context.Context, query string, sort string, limit int, offset int) ([]Profile, error) {
	if r.suggestProfilesFn == nil {
		return r.Reader.SearchProfiles(ctx, query, limit)
	}
	if sort != "relevant" && sort != "latest" {
		return nil, fmt.Errorf("unsupported profile sort %s", sort)
	}
	_ = offset
	return r.suggestProfilesFn(ctx, query, limit)
}

type fakeMeiliSearcher struct {
	searchNotesFn     func(context.Context, string, string, *time.Duration, string, int, int) ([]json.RawMessage, error)
	searchProfilesFn  func(context.Context, string, string, int, int) ([]Profile, error)
	suggestProfilesFn func(context.Context, string, int) ([]Profile, error)
	suggestHashtagsFn func(context.Context, string, int) ([]HashtagSuggestion, error)
}

func (f fakeMeiliSearcher) SearchNotes(ctx context.Context, query string, sort string, window *time.Duration, language string, limit int, offset int) ([]json.RawMessage, error) {
	if f.searchNotesFn != nil {
		return f.searchNotesFn(ctx, query, sort, window, language, limit, offset)
	}
	return nil, nil
}
func (f fakeMeiliSearcher) SearchProfiles(ctx context.Context, q string, sort string, limit int, offset int) ([]Profile, error) {
	if f.searchProfilesFn != nil {
		return f.searchProfilesFn(ctx, q, sort, limit, offset)
	}
	return nil, nil
}
func (f fakeMeiliSearcher) SuggestProfiles(ctx context.Context, q string, limit int) ([]Profile, error) {
	if f.suggestProfilesFn != nil {
		return f.suggestProfilesFn(ctx, q, limit)
	}
	return nil, nil
}
func (f fakeMeiliSearcher) SuggestHashtags(ctx context.Context, q string, limit int) ([]HashtagSuggestion, error) {
	if f.suggestHashtagsFn != nil {
		return f.suggestHashtagsFn(ctx, q, limit)
	}
	return nil, nil
}
func (f fakeMeiliSearcher) SearchDocuments(context.Context, string, int) ([]SearchDocument, error) {
	return nil, nil
}

func TestSearchSuggestions_MeiliEmptyFallsBackToPostgres(t *testing.T) {
	t.Parallel()
	pgCalled := false
	svc := mustNewServiceWithOptions(t, readerWithSuggestionSearch{
		Reader: fakeReader{},
		suggestProfilesFn: func(_ context.Context, q string, _ int) ([]Profile, error) {
			pgCalled = true
			return []Profile{{Pubkey: "pk_from_pg"}}, nil
		},
		suggestHashtagsFn: func(context.Context, string, int) ([]HashtagSuggestion, error) {
			return []HashtagSuggestion{}, nil
		},
	}, ServiceOptions{
		MeilisearchSearcher: fakeMeiliSearcher{
			searchProfilesFn: func(context.Context, string, string, int, int) ([]Profile, error) {
				return []Profile{}, nil
			},
			suggestHashtagsFn: func(context.Context, string, int) ([]HashtagSuggestion, error) {
				return []HashtagSuggestion{}, nil
			},
		},
	})
	out, err := svc.SearchSuggestions(context.Background(), "fiatjaf", 5)
	if err != nil {
		t.Fatalf("SearchSuggestions returned error: %v", err)
	}
	if !pgCalled {
		t.Fatal("expected PostgreSQL suggest fallback to be called")
	}
	if len(out.Profiles) != 1 || out.Profiles[0].Pubkey != "pk_from_pg" {
		t.Fatalf("expected PostgreSQL fallback profiles, got %#v", out.Profiles)
	}
}

func TestSearchSuggestions_MeiliHitSkipsFallback(t *testing.T) {
	t.Parallel()
	svc := mustNewServiceWithOptions(t, readerWithSuggestionSearch{
		Reader: fakeReader{},
		suggestProfilesFn: func(context.Context, string, int) ([]Profile, error) {
			t.Fatal("PostgreSQL suggest should not be called when Meili returns results")
			return nil, nil
		},
	}, ServiceOptions{
		MeilisearchSearcher: fakeMeiliSearcher{
			searchProfilesFn: func(context.Context, string, string, int, int) ([]Profile, error) {
				return []Profile{{Pubkey: "pk_from_meili"}}, nil
			},
			suggestHashtagsFn: func(context.Context, string, int) ([]HashtagSuggestion, error) {
				return []HashtagSuggestion{{Hashtag: "nostr"}}, nil
			},
		},
	})
	out, err := svc.SearchSuggestions(context.Background(), "alice", 5)
	if err != nil {
		t.Fatalf("SearchSuggestions returned error: %v", err)
	}
	if len(out.Profiles) != 1 || out.Profiles[0].Pubkey != "pk_from_meili" {
		t.Fatalf("expected Meili profiles, got %#v", out.Profiles)
	}
}

func TestSearchProfiles_MeiliEmptyFallsBackToPostgres(t *testing.T) {
	t.Parallel()
	pgCalled := false
	svc := mustNewServiceWithOptions(t, readerWithAdvancedSearch{
		Reader: fakeReader{},
		searchProfilesFn: func(_ context.Context, q string, _ string, _ int, _ int) ([]Profile, error) {
			pgCalled = true
			return []Profile{{Pubkey: "pk_from_pg"}}, nil
		},
	}, ServiceOptions{
		MeilisearchSearcher: fakeMeiliSearcher{
			searchProfilesFn: func(context.Context, string, string, int, int) ([]Profile, error) {
				return []Profile{}, nil
			},
		},
	})
	out, err := svc.SearchProfiles(context.Background(), ProfileSearchParams{
		Query: "the meme bay",
		Sort:  "relevant",
		Limit: 5,
	})
	if err != nil {
		t.Fatalf("SearchProfiles returned error: %v", err)
	}
	if !pgCalled {
		t.Fatal("expected PostgreSQL profile search fallback to be called")
	}
	if len(out) != 1 || out[0].Pubkey != "pk_from_pg" {
		t.Fatalf("expected PostgreSQL fallback profiles, got %#v", out)
	}
}

func mustRawEvent(t *testing.T, id string, pubkey string) json.RawMessage {
	t.Helper()
	return json.RawMessage(fmt.Sprintf(`{"id":"%s","pubkey":"%s"}`, id, pubkey))
}

func eventID(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var event struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatalf("unmarshal event: %v", err)
	}
	return event.ID
}

func TestSearchAndNotesShareFreshFirstHit(t *testing.T) {
	now := time.Now().Unix()
	notes := []json.RawMessage{
		json.RawMessage(fmt.Sprintf(`{"id":"old","pubkey":"oldpk","created_at":%d,"content":"bitcoin"}`, now-2*365*24*3600)),
		json.RawMessage(fmt.Sprintf(`{"id":"fresh","pubkey":"freshpk","created_at":%d,"content":"bitcoin discussion continues in public today"}`, now-1800)),
	}
	reader := readerWithAdvancedSearch{
		Reader: fakeReader{},
		searchNotesFn: func(_ context.Context, _ string, _ string, _ *time.Duration, _ string, limit int, offset int) ([]json.RawMessage, error) {
			if offset >= len(notes) {
				return []json.RawMessage{}, nil
			}
			end := offset + limit
			if end > len(notes) {
				end = len(notes)
			}
			return notes[offset:end], nil
		},
		searchProfilesFn: func(_ context.Context, _ string, _ string, _ int, _ int) ([]Profile, error) {
			return []Profile{
				{Pubkey: "partial", ProfileJSON: json.RawMessage(`{"name":"jack sparrow"}`)},
				{Pubkey: "exact", ProfileJSON: json.RawMessage(`{"name":"jack"}`)},
			}, nil
		},
	}
	svc := mustNewService(t, reader)
	combined, err := svc.Search(context.Background(), "bitcoin", 5)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	page, err := svc.SearchNotes(context.Background(), NotesSearchParams{Query: "bitcoin", Limit: 5, Sort: "relevant"})
	if err != nil {
		t.Fatalf("SearchNotes: %v", err)
	}
	if len(combined.Events) == 0 || len(page) == 0 {
		t.Fatalf("expected notes, combined=%d page=%d", len(combined.Events), len(page))
	}
	if eventID(t, combined.Events[0]) != "fresh" || eventID(t, page[0]) != eventID(t, combined.Events[0]) {
		t.Fatalf("first hits differ: combined=%s page=%s", eventID(t, combined.Events[0]), eventID(t, page[0]))
	}

	profiles, err := svc.SearchProfiles(context.Background(), ProfileSearchParams{Query: "jack", Limit: 5, Sort: "relevant"})
	if err != nil {
		t.Fatalf("SearchProfiles: %v", err)
	}
	suggestions, err := svc.SearchSuggestions(context.Background(), "jack", 5)
	if err != nil {
		t.Fatalf("SearchSuggestions: %v", err)
	}
	if len(profiles) == 0 || len(suggestions.Profiles) == 0 || profiles[0].Pubkey != "exact" || suggestions.Profiles[0].Pubkey != profiles[0].Pubkey {
		t.Fatalf("profile heads differ: search=%#v suggest=%#v", profiles, suggestions.Profiles)
	}
	if len(suggestions.Notes) == 0 || len(suggestions.Notes) > 3 {
		t.Fatalf("suggest notes length = %d", len(suggestions.Notes))
	}
}

func TestSearchNotes_AuthorCapOnReturnedPage(t *testing.T) {
	now := time.Now().Unix()
	var notes []json.RawMessage
	for i := 0; i < 12; i++ {
		notes = append(notes, json.RawMessage(fmt.Sprintf(
			`{"id":"spam-%d","pubkey":"spam","created_at":%d,"content":"bitcoin price update number %d stays unique"}`,
			i, now-int64(i*60), i,
		)))
	}
	for i := 0; i < 18; i++ {
		notes = append(notes, json.RawMessage(fmt.Sprintf(
			`{"id":"human-%d","pubkey":"human-%d","created_at":%d,"content":"bitcoin community thread %d with prose about adoption"}`,
			i, i, now-int64(30+i), i,
		)))
	}
	reader := readerWithAdvancedSearch{
		Reader: fakeReader{},
		searchNotesFn: func(_ context.Context, _ string, _ string, _ *time.Duration, _ string, limit int, offset int) ([]json.RawMessage, error) {
			if offset >= len(notes) {
				return []json.RawMessage{}, nil
			}
			end := offset + limit
			if end > len(notes) {
				end = len(notes)
			}
			return notes[offset:end], nil
		},
	}
	svc := mustNewService(t, reader)
	page, err := svc.SearchNotes(context.Background(), NotesSearchParams{Query: "bitcoin", Limit: 20, Sort: "relevant"})
	if err != nil {
		t.Fatalf("SearchNotes: %v", err)
	}
	counts := map[string]int{}
	for _, raw := range page {
		var event struct {
			Pubkey string `json:"pubkey"`
		}
		if err := json.Unmarshal(raw, &event); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		counts[event.Pubkey]++
	}
	if counts["spam"] > 2 {
		t.Fatalf("spam author count = %d in %#v", counts["spam"], counts)
	}
}

func TestSearchNotes_StaleIndexUsesStoreRecency(t *testing.T) {
	now := time.Now().Unix()
	old := json.RawMessage(fmt.Sprintf(`{"id":"old","pubkey":"oldpk","created_at":%d,"content":"bitcoin"}`, now-10*24*3600))
	fresh := json.RawMessage(fmt.Sprintf(`{"id":"fresh","pubkey":"freshpk","created_at":%d,"content":"bitcoin discussion continues in public today"}`, now-600))
	svc := mustNewServiceWithOptions(t, readerWithAdvancedSearch{
		Reader: fakeReader{},
		searchNotesFn: func(_ context.Context, _ string, sort string, window *time.Duration, _ string, _ int, _ int) ([]json.RawMessage, error) {
			if sort != "latest" || window == nil || *window != 24*time.Hour {
				t.Fatalf("store supplement args sort=%s window=%v", sort, window)
			}
			return []json.RawMessage{fresh}, nil
		},
	}, ServiceOptions{
		MeilisearchSearcher: fakeMeiliSearcher{
			searchNotesFn: func(context.Context, string, string, *time.Duration, string, int, int) ([]json.RawMessage, error) {
				return []json.RawMessage{old}, nil
			},
		},
	})
	page, err := svc.SearchNotes(context.Background(), NotesSearchParams{Query: "bitcoin", Limit: 5, Sort: "relevant"})
	if err != nil {
		t.Fatalf("SearchNotes: %v", err)
	}
	if len(page) == 0 || eventID(t, page[0]) != "fresh" {
		t.Fatalf("first note = %s", page)
	}
}

type hashtagNotesSearchReader struct {
	readerWithAdvancedSearch
	rows []readmodel.TrendingNote
}

func (r hashtagNotesSearchReader) GetHashtagNotes(context.Context, string, string, string, int, int) ([]readmodel.TrendingNote, error) {
	return r.rows, nil
}

func TestSearchNotes_EmptyIndexUsesHashtagFeed(t *testing.T) {
	now := time.Now().Unix()
	svc := mustNewServiceWithOptions(t, hashtagNotesSearchReader{
		readerWithAdvancedSearch: readerWithAdvancedSearch{Reader: fakeReader{}},
		rows: []readmodel.TrendingNote{{
			EventID:      "tagged",
			AuthorPubkey: "human",
			CreatedAt:    now - 120,
			Content:      "bitcoin is what people are actually talking about",
			ReplyCount:   4,
		}},
	}, ServiceOptions{MeilisearchSearcher: fakeMeiliSearcher{}})
	page, err := svc.SearchNotes(context.Background(), NotesSearchParams{Query: "bitcoin", Limit: 5, Sort: "relevant"})
	if err != nil {
		t.Fatalf("SearchNotes: %v", err)
	}
	if len(page) != 1 || eventID(t, page[0]) != "tagged" {
		t.Fatalf("page = %#v", page)
	}
}

func TestSearchProfiles_DropsURLNamesForRelayQuery(t *testing.T) {
	svc := mustNewService(t, readerWithAdvancedSearch{
		Reader: fakeReader{},
		searchProfilesFn: func(context.Context, string, string, int, int) ([]Profile, error) {
			return []Profile{
				{Pubkey: "url", ProfileJSON: json.RawMessage(`{"name":"wss://relay.damus.io:1234"}`)},
				{Pubkey: "human", ProfileJSON: json.RawMessage(`{"name":"Damus","nip05":"damus@damus.io"}`)},
			}, nil
		},
	})
	profiles, err := svc.SearchProfiles(context.Background(), ProfileSearchParams{Query: "relay.damus.io", Limit: 10, Sort: "relevant"})
	if err != nil {
		t.Fatalf("SearchProfiles: %v", err)
	}
	if len(profiles) != 1 || profiles[0].Pubkey != "human" {
		t.Fatalf("profiles = %#v", profiles)
	}
}

type projectedProfileReader struct {
	Reader
	called bool
}

func (r *projectedProfileReader) SearchProjectedProfileMatches(context.Context, string, int, int) ([]Profile, error) {
	r.called = true
	return []Profile{{Pubkey: "mentions-key"}}, nil
}

func TestProfilePageUsesProjectionOnIdentifierMiss(t *testing.T) {
	reader := &projectedProfileReader{Reader: fakeReader{}}
	svc := mustNewServiceWithOptions(t, reader, ServiceOptions{MeilisearchSearcher: fakeMeiliSearcher{searchProfilesFn: func(context.Context, string, string, int, int) ([]Profile, error) {
		t.Fatal("identifier miss reached text search")
		return nil, nil
	}}})
	page, err := svc.SearchProfilesPage(t.Context(), ProfileSearchParams{Query: strings.Repeat("a", 64), Limit: 5}, false)
	if err != nil || !reader.called || len(page.Profiles) != 1 || page.Profiles[0].Pubkey != "mentions-key" {
		t.Fatalf("page %#v error %v", page, err)
	}
}

func TestProfilePageReturnsFallbackErrorAfterEmptyIndexResponse(t *testing.T) {
	svc := mustNewServiceWithOptions(t, readerWithAdvancedSearch{Reader: fakeReader{}, searchProfilesFn: func(ctx context.Context, _ string, _ string, _ int, _ int) ([]Profile, error) {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > postgresFallbackBudget {
			t.Fatal("unbounded SQL fallback")
		}
		return nil, context.DeadlineExceeded
	}}, ServiceOptions{MeilisearchSearcher: fakeMeiliSearcher{}})
	_, err := svc.SearchProfilesPage(t.Context(), ProfileSearchParams{Query: "the meme bay", Limit: 5}, false)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
}

func TestSearchHexExpiredBudgetDoesNotStartOptionalWork(t *testing.T) {
	key := strings.Repeat("a", 64)
	for _, cancelInEvent := range []bool{false, true} {
		ctx, cancel := context.WithCancel(WithSearchDiagnostics(t.Context()))
		var eventCalls int
		svc := mustNewServiceWithOptions(t, fakeReader{
			getEventRawByIDFn: func(context.Context, string) (json.RawMessage, error) { return nil, store.ErrNotFound },
			getProfileByPubkeyFn: func(context.Context, string) (store.ProfileProjection, error) {
				return store.ProfileProjection{}, store.ErrNotFound
			},
		}, ServiceOptions{FallbackReader: fakeFallbackReader{
			fetchEventsByIDsFn: func(context.Context, []string) (map[string]json.RawMessage, error) {
				eventCalls++
				cancel()
				return nil, context.Canceled
			},
			fetchProfilesByPubkeysFn: func(context.Context, []string) (map[string]readmodel.ObservedProfile, error) {
				t.Error("profile lookup after cancellation")
				return nil, nil
			},
		}})
		if !cancelInEvent {
			cancel()
		}
		result, err := svc.SearchPrepared(ctx, GlobalSearchParams{Query: key, IncludeSuggestions: true})
		cancel()
		faults := CurrentSearchDiagnostics(ctx).SurfaceErrors
		if err != nil || len(result.Events)+len(result.Profiles) > 0 || faults["profiles"] != "lookup_unavailable" || faults["notes"] != "lookup_unavailable" || (eventCalls == 1) != cancelInEvent {
			t.Fatalf("calls=%d faults=%v err=%v", eventCalls, faults, err)
		}
	}
}
