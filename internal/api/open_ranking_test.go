package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestOpenRankingValidatesRequestsBeforeReadingScores(t *testing.T) {
	handlers := Handlers{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+OpenRankingStatsPath, handlers.PostOpenRankingStats)
	mux.HandleFunc("POST "+OpenRankingRankPath, handlers.PostOpenRankingRank)
	mux.HandleFunc("POST "+OpenRankingSearchPath, handlers.PostOpenRankingSearch)
	server := WithOpenRankingHTTP(mux, OpenRankingExtensions{Search: true})
	key := strings.Repeat("a", 64)
	for _, test := range []struct {
		name   string
		path   string
		body   string
		status int
	}{
		{"malformed JSON", OpenRankingStatsPath, `{`, 400},
		{"trailing JSON", OpenRankingStatsPath, `{} {}`, 400},
		{"wrong key type", OpenRankingStatsPath, `{"pubkey":34}`, 422},
		{"uppercase key", OpenRankingStatsPath, `{"pubkey":"` + strings.ToUpper(key) + `"}`, 422},
		{"unsupported algorithm", OpenRankingStatsPath, `{"pubkey":"` + key + `","algorithm":"other"}`, 422},
		{"empty keys", OpenRankingRankPath, `{"pubkeys":[]}`, 422},
		{"invalid keys", OpenRankingRankPath, `{"pubkeys":[null]}`, 422},
		{"nonpositive limit", OpenRankingRankPath, `{"pubkeys":["` + key + `"],"limit":0}`, 422},
		{"fractional limit", OpenRankingRankPath, `{"pubkeys":["` + key + `"],"limit":1.5}`, 422},
		{"null limit", OpenRankingRankPath, `{"pubkeys":["` + key + `"],"limit":null}`, 422},
		{"batch too large", OpenRankingRankPath, `{"pubkeys":[` + strings.Repeat(`"`+key+`",`, 1000) + `"` + key + `"]}`, 413},
		{"body too large", OpenRankingRankPath, strings.Repeat(" ", openRankingBodyLimit+1) + `{}`, 413},
		{"missing search query", OpenRankingSearchPath, `{"limit":1}`, 422},
		{"blank search query", OpenRankingSearchPath, `{"query":"   "}`, 422},
		{"long search query", OpenRankingSearchPath, `{"query":"` + strings.Repeat("α", 513) + `"}`, 422},
		{"search algorithm limited to search", OpenRankingStatsPath, `{"pubkey":"` + key + `","algorithm":"nostrmash-profile-relevance-v1"}`, 422},
		{"search cannot accept a personalized variant", OpenRankingSearchPath, `{"query":"nostr","algorithm":"personalized","pov":"` + key + `"}`, 422},
		{"large search limit", OpenRankingSearchPath, `{"query":"nostr","limit":101}`, 422},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, test.path, strings.NewReader(test.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, req)
			if rec.Code != test.status || rec.Header().Get("Access-Control-Allow-Origin") != "*" || rec.Header().Get("X-Reason") == "" {
				t.Fatalf("got %d %v %s, want %d with CORS and X-Reason", rec.Code, rec.Header(), rec.Body, test.status)
			}
		})
	}
}

func TestOpenRankingCORSIncludesEarlyMiddlewareResponses(t *testing.T) {
	acquirer := &scriptedAcquirer{err: errors.New("busy")}
	mux := http.NewServeMux()
	handlers := Handlers{}
	mux.HandleFunc("GET "+OpenRankingCapabilitiesPath, handlers.GetOpenRankingCapabilities)
	server := WithOpenRankingHTTP(WithHTTPRateLimit(
		HTTPRateLimitOptions{BatchRPM: 1, DefaultBurst: 1},
		withDBAcquireBudget(acquirer, time.Second, mux),
	), OpenRankingExtensions{})

	for _, test := range []struct {
		method string
		path   string
		status int
	}{
		{http.MethodGet, OpenRankingCapabilitiesPath, 200},
		{http.MethodPost, OpenRankingRankPath, 503},
		{http.MethodPost, OpenRankingRankPath, 429},
		{http.MethodOptions, OpenRankingRankPath, 200},
		{http.MethodGet, OpenRankingRankPath, 405},
	} {
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, httptest.NewRequest(test.method, test.path, nil))
		if rec.Code != test.status || rec.Header().Get("Access-Control-Allow-Origin") != "*" ||
			rec.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("%s %s: got %d %v, want %d with CORS and JSON", test.method, test.path, rec.Code, rec.Header(), test.status)
		}
		if test.status >= 400 && rec.Header().Get("X-Reason") == "" {
			t.Fatalf("HTTP %d missing X-Reason", rec.Code)
		}
	}
	if acquirer.calls != 1 {
		t.Fatalf("unexpected database admission checks: %d", acquirer.calls)
	}
}

func TestOpenRankingTTLAtFreshnessBoundary(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	const maxAge = 3 * time.Hour
	for _, test := range []struct {
		name    string
		age     time.Duration
		seconds int
	}{
		{name: "fresh", seconds: 60},
		{name: "rounded down before expiry", age: maxAge - 1500*time.Millisecond, seconds: 1},
		{name: "under one cacheable second", age: maxAge - 999*time.Millisecond},
		{name: "at expiry", age: maxAge},
		{name: "stale", age: maxAge + time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := openRankingTTL(now.Add(-test.age), now, maxAge); got != test.seconds {
				t.Fatalf("TTL = %d, want %d", got, test.seconds)
			}
		})
	}
}
