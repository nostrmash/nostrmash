package api

import (
	"context"
	"net/http"
)

type openRankingContextKey struct{}

func isOpenRankingRequest(ctx context.Context) bool {
	enabled, _ := ctx.Value(openRankingContextKey{}).(bool)
	return enabled
}

// WithOpenRankingHTTP applies the protocol's HTTP rules before rate limiting
// and database admission can write responses. Preflight needs neither.
func WithOpenRankingHTTP(next http.Handler, extensions OpenRankingExtensions) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var allowed string
		var methodAllowed bool
		switch r.URL.Path {
		case OpenRankingCapabilitiesPath:
			allowed = "GET, HEAD, OPTIONS"
			methodAllowed = r.Method == http.MethodGet || r.Method == http.MethodHead
		case OpenRankingStatsPath, OpenRankingRankPath, OpenRankingSearchPath, OpenRankingFollowersPath, OpenRankingRecommendationsPath:
			if (r.URL.Path == OpenRankingSearchPath && !extensions.Search) ||
				(r.URL.Path == OpenRankingFollowersPath && !extensions.Followers) ||
				(r.URL.Path == OpenRankingRecommendationsPath && !extensions.Recommendations) {
				next.ServeHTTP(w, r)
				return
			}
			allowed = "POST, OPTIONS"
			methodAllowed = r.Method == http.MethodPost
		default:
			next.ServeHTTP(w, r)
			return
		}

		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Expose-Headers", "Retry-After, X-Reason")
		w.Header().Set("Cache-Control", "no-store")
		// Record a fixed route for preflight, rate limiting, and overload,
		// which can all complete before the mux assigns its route pattern.
		r.Pattern = r.URL.Path
		r = r.WithContext(context.WithValue(r.Context(), openRankingContextKey{}, true))
		if r.Method == http.MethodOptions {
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
			w.Header().Set("Access-Control-Allow-Methods", allowed)
			writeJSON(w, http.StatusOK, struct{}{})
			return
		}
		if !methodAllowed {
			w.Header().Set("Allow", allowed)
			writeError(r.Context(), w, http.StatusMethodNotAllowed, "method_not_allowed", "method is not allowed for this endpoint")
			return
		}
		next.ServeHTTP(w, r)
	})
}
