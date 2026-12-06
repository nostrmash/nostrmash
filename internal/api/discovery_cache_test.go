package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	storeread "github.com/nostrmash/nostrmash/internal/store/read"
)

func TestBuildPublicCacheKey_NormalizesAndSortsParams(t *testing.T) {
	keyA := buildPublicCacheKey("discovery:example", map[string]any{
		"q":      "  nostr   mash ",
		"limit":  10,
		"offset": 2,
	})
	keyB := buildPublicCacheKey("discovery:example", map[string]any{
		"offset": 2,
		"q":      "nostr mash",
		"limit":  10,
	})

	if keyA != keyB {
		t.Fatalf("expected equivalent normalized keys, got %q and %q", keyA, keyB)
	}
}

func TestDiscoveryCache_KeyNormalizationForHashtagSummary(t *testing.T) {
	calls := 0
	cacheEnabled := true
	h := mustNewHandlersWithOptions(t, fakeEventReader{
		getHashtagSummaryFn: func(_ context.Context, _ string) (storeread.HashtagSummary, error) {
			calls++
			return storeread.HashtagSummary{
				Hashtag: "nostr",
				Activity: storeread.HashtagActivityStats{
					All: storeread.HashtagActivity{EventCount: 1, UniqueAuthors: 1},
				},
			}, nil
		},
	}, HandlersOptions{
		MaxBatchSize: 200,
		DiscoveryCache: &DiscoveryCacheOptions{
			Enabled:      &cacheEnabled,
			MaxEntries:   8,
			DiscoveryTTL: time.Minute,
		},
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/discovery/hashtags/{hashtag}", h.GetHashtagSummary)

	for _, path := range []string{
		"/api/v1/discovery/hashtags/%23Nostr",
		"/api/v1/discovery/hashtags/nostr",
	} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("unexpected status for %s: got %d want %d", path, rec.Code, http.StatusOK)
		}
	}

	if calls != 1 {
		t.Fatalf("expected one backend call for normalized hashtag cache key, got %d", calls)
	}
}

func TestDiscoveryCache_HitMissObserver(t *testing.T) {
	cacheEnabled := true
	var lookups []string
	h := mustNewHandlersWithOptions(t, fakeEventReader{
		getTrendingNotesFn: func(_ context.Context, _ time.Duration, _ int, _ int) ([]storeread.TrendingNote, error) {
			return []storeread.TrendingNote{
				{EventID: "evt_1", AuthorPubkey: "pk_1", CreatedAt: 1700000000, Content: "ok"},
			}, nil
		},
	}, HandlersOptions{
		MaxBatchSize: 200,
		DiscoveryCache: &DiscoveryCacheOptions{
			Enabled:      &cacheEnabled,
			MaxEntries:   8,
			DiscoveryTTL: time.Minute,
		},
		CacheLookupObserver: func(family, endpoint string, hit bool) {
			result := "miss"
			if hit {
				result = "hit"
			}
			lookups = append(lookups, family+":"+endpoint+":"+result)
		},
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/discovery/notes/trending", h.GetTrendingNotes)

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/discovery/notes/trending?window=24h&limit=1&offset=0", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("unexpected status: got %d want %d", rec.Code, http.StatusOK)
		}
	}

	if len(lookups) != 2 || lookups[0] != "discovery:trending_notes:miss" || lookups[1] != "discovery:trending_notes:hit" {
		t.Fatalf("unexpected lookup observer sequence: %#v", lookups)
	}
}

func TestDiscoveryCache_DoesNotStoreDegradedEmptyList(t *testing.T) {
	calls := 0
	cacheEnabled := true
	h := mustNewHandlersWithOptions(t, fakeEventReader{
		getTrendingNotesFn: func(_ context.Context, _ time.Duration, _ int, _ int) ([]storeread.TrendingNote, error) {
			calls++
			if calls == 1 {
				return nil, errors.New("canceling statement due to statement timeout")
			}
			return []storeread.TrendingNote{
				{EventID: "evt_1", AuthorPubkey: "pk_1", CreatedAt: 1700000000, Content: "ok"},
			}, nil
		},
	}, HandlersOptions{
		MaxBatchSize: 200,
		DiscoveryCache: &DiscoveryCacheOptions{
			Enabled:      &cacheEnabled,
			MaxEntries:   8,
			DiscoveryTTL: time.Minute,
		},
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/discovery/notes/trending", h.GetTrendingNotes)

	first := httptest.NewRecorder()
	mux.ServeHTTP(first, httptest.NewRequest(http.MethodGet, "/api/v1/discovery/notes/trending?window=24h&limit=20", nil))
	if first.Code != http.StatusOK {
		t.Fatalf("unexpected status: got %d body=%s", first.Code, first.Body.String())
	}
	var failed map[string]any
	if err := json.Unmarshal(first.Body.Bytes(), &failed); err != nil {
		t.Fatalf("decode failed response: %v", err)
	}
	if failed["degraded"] != true {
		t.Fatalf("expected degraded payload, got %#v", failed)
	}

	second := httptest.NewRecorder()
	mux.ServeHTTP(second, httptest.NewRequest(http.MethodGet, "/api/v1/discovery/notes/trending?window=24h&limit=20", nil))
	if second.Code != http.StatusOK {
		t.Fatalf("unexpected status: got %d body=%s", second.Code, second.Body.String())
	}
	var recovered map[string]any
	if err := json.Unmarshal(second.Body.Bytes(), &recovered); err != nil {
		t.Fatalf("decode recovered response: %v", err)
	}
	if recovered["degraded"] == true {
		t.Fatalf("expected the retry to replace the empty failure, got %#v", recovered)
	}
	notes, ok := recovered["notes"].([]any)
	if !ok || len(notes) != 1 {
		t.Fatalf("expected the recovered ranking, got %#v", recovered["notes"])
	}
	if calls != 2 {
		t.Fatalf("expected the failed build to be uncached, got %d calls", calls)
	}
}

func TestDiscoveryCache_SetsCacheControlFromFamilyTTL(t *testing.T) {
	cacheEnabled := true
	h := mustNewHandlersWithOptions(t, fakeEventReader{
		getTrendingNotesFn: func(_ context.Context, _ time.Duration, _ int, _ int) ([]storeread.TrendingNote, error) {
			return []storeread.TrendingNote{
				{EventID: "evt_1", AuthorPubkey: "pk_1", CreatedAt: 1700000000, Content: "ok"},
			}, nil
		},
	}, HandlersOptions{
		MaxBatchSize: 200,
		DiscoveryCache: &DiscoveryCacheOptions{
			Enabled:      &cacheEnabled,
			MaxEntries:   8,
			DiscoveryTTL: time.Minute,
		},
	})

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/discovery/notes/trending", h.GetTrendingNotes)

	// Both the build (miss) path and the cached (hit) path must carry the
	// same HTTP cache semantics mirroring the 60s family TTL.
	want := "public, max-age=60, s-maxage=60, stale-while-revalidate=60"
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/discovery/notes/trending?window=24h&limit=1&offset=0", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("unexpected status: got %d want %d", rec.Code, http.StatusOK)
		}
		if got := rec.Header().Get("Cache-Control"); got != want {
			t.Fatalf("request %d: unexpected Cache-Control: got %q want %q", i, got, want)
		}
		if got := rec.Header().Get("CDN-Cache-Control"); got != want {
			t.Fatalf("request %d: unexpected CDN-Cache-Control: got %q want %q", i, got, want)
		}
		if got := rec.Header().Get("Surrogate-Control"); got != want {
			t.Fatalf("request %d: unexpected Surrogate-Control: got %q want %q", i, got, want)
		}
	}
}

func TestAccountStatsSurvivesDiscoveryCacheEviction(t *testing.T) {
	h := mustNewHandlersWithOptions(t, fakeEventReader{}, HandlersOptions{
		DiscoveryCache: &DiscoveryCacheOptions{MaxEntries: 1},
	})
	policy := h.newPublicCachePolicy(publicCacheFamilyStats, "account_stats", nil)
	calls := 0
	build := func(context.Context) (map[string]any, error) {
		calls++
		return map[string]any{"profiles": 123}, nil
	}
	for i := 0; i < 2; i++ {
		if err := h.servePublicCached(context.Background(), httptest.NewRecorder(), policy, build); err != nil {
			t.Fatal(err)
		}
		h.discoveryCache.set("another-key", []byte("{}"), time.Minute)
	}
	if calls != 1 {
		t.Fatalf("global stats rebuilt %d times", calls)
	}
}
