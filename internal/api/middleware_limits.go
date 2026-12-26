package api

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
)

// HTTPRateLimitOptions controls API-side per-client request limiting.
type HTTPRateLimitOptions struct {
	DefaultRPM      int
	DefaultBurst    int
	SearchRPM       int
	BatchRPM        int
	DiscoveryRPM    int
	SuggestRPM      int
	PublicStatsRPM  int
	PersonalizedRPM int
	CallerShadow    *CallerShadow
}

// WithHTTPRateLimit applies per-IP token-bucket limits for public HTTP APIs.
func WithHTTPRateLimit(opts HTTPRateLimitOptions, next http.Handler) http.Handler {
	limiter := newRateLimiter(opts)
	if opts.CallerShadow != nil {
		limiter.shadowCohort = "legacy"
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isRateLimitExemptPath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		plan := limiter.planForRequest(r)
		if !plan.enabled {
			next.ServeHTTP(w, r)
			return
		}
		clientIP := requestClientIP(r)
		if clientIP == "" {
			clientIP = "unknown"
		}
		now := time.Now()
		allowed := limiter.allow(clientIP+":"+plan.bucket, plan.rpm, plan.burst, now)
		if opts.CallerShadow != nil {
			opts.CallerShadow.observe(r, plan, now, allowed)
		}
		if !allowed {
			metrics.IncHTTPRateLimitRejection("ingress", plan.bucket)
			recordDirectLookupHTTPRejection(r, "rate_limit")
			setRateLimitRetryAfter(w, 60/float64(plan.rpm))
			writeError(r.Context(), w, http.StatusTooManyRequests, "rate_limited", "too many requests")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Advertise a full token refill interval, rounded up to HTTP delay-seconds.
func setRateLimitRetryAfter(w http.ResponseWriter, seconds float64) {
	w.Header().Set("Retry-After", strconv.FormatFloat(math.Ceil(seconds), 'f', 0, 64))
}

func isRateLimitExemptPath(path string) bool {
	switch path {
	case "/health", "/ready", "/metrics":
		return true
	default:
		return false
	}
}

type rateBucket struct {
	tokens float64
	last   time.Time
}

type rateLimitPlan struct {
	enabled bool
	bucket  string
	rpm     int
	burst   int
}

type rateLimiter struct {
	mu           sync.Mutex
	buckets      map[string]rateBucket
	opts         HTTPRateLimitOptions
	lastSweep    time.Time
	maxKeys      int
	shadowCohort string
}

// Bucket eviction bounds are chosen so eviction is semantically lossless: any
// configured class refills a full burst well within bucketIdleEviction, so a
// re-created bucket is indistinguishable from the evicted one. Without
// eviction the map grows one entry per client IP + class forever, which is an
// unbounded-memory path exposed to the public internet.
const (
	bucketSweepInterval = time.Minute
	bucketIdleEviction  = 10 * time.Minute
)

func newRateLimiter(opts HTTPRateLimitOptions) *rateLimiter {
	if opts.DefaultBurst <= 0 {
		opts.DefaultBurst = 1
	}
	return &rateLimiter{
		buckets: make(map[string]rateBucket),
		opts:    opts,
	}
}

// sweepLocked drops buckets idle long enough to be fully refilled. Callers
// must hold l.mu. Runs at most once per bucketSweepInterval so the map scan
// cost is amortized across requests instead of needing a janitor goroutine.
func (l *rateLimiter) sweepLocked(now time.Time) bool {
	if now.Sub(l.lastSweep) < bucketSweepInterval {
		return false
	}
	l.lastSweep = now
	for key, b := range l.buckets {
		if now.Sub(b.last) >= bucketIdleEviction {
			delete(l.buckets, key)
		}
	}
	return true
}

func (l *rateLimiter) planForRequest(r *http.Request) rateLimitPlan {
	rpm := l.opts.DefaultRPM
	bucket := "default"
	burst := l.opts.DefaultBurst
	switch classifyPublicRequest(r) {
	case publicEndpointClassSearch:
		if l.opts.SearchRPM > 0 {
			rpm = l.opts.SearchRPM
		}
		bucket = "search"
	case publicEndpointClassDiscovery:
		if l.opts.DiscoveryRPM > 0 {
			rpm = l.opts.DiscoveryRPM
		}
		bucket = "discovery"
	case publicEndpointClassPersonalized:
		rpm = l.opts.PersonalizedRPM
		if rpm <= 0 {
			rpm = 30
		}
		bucket = "personalized"
	case publicEndpointClassSuggest:
		if l.opts.SuggestRPM > 0 {
			rpm = l.opts.SuggestRPM
		}
		bucket = "suggest"
	case publicEndpointClassPublicStats:
		if l.opts.PublicStatsRPM > 0 {
			rpm = l.opts.PublicStatsRPM
		}
		bucket = "public_stats"
	case publicEndpointClassBatch:
		if l.opts.BatchRPM > 0 {
			rpm = l.opts.BatchRPM
		}
		bucket = "batch"
	case publicEndpointClassOpenRanking:
		if l.opts.BatchRPM > 0 {
			rpm = l.opts.BatchRPM
		}
		bucket = "open_ranking"
		burst = min(burst, 4)
	}
	return rateLimitPlan{
		enabled: rpm > 0,
		bucket:  bucket,
		rpm:     rpm,
		burst:   burst,
	}
}

func (l *rateLimiter) allow(key string, rpm int, burst int, now time.Time) bool {
	allowed, _ := l.check(key, rpm, burst, now)
	return allowed
}

func (l *rateLimiter) check(key string, rpm int, burst int, now time.Time) (allowed, tracked bool) {
	if rpm <= 0 {
		return true, true
	}
	if burst <= 0 {
		burst = 1
	}
	refillPerSecond := float64(rpm) / 60.0
	l.mu.Lock()
	if swept := l.sweepLocked(now); swept && l.shadowCohort != "" {
		active := len(l.buckets)
		defer metrics.ObserveHTTPCallerBucketCount(l.shadowCohort, active)
	}
	defer l.mu.Unlock()
	b, exists := l.buckets[key]
	if !exists && l.maxKeys > 0 && len(l.buckets) >= l.maxKeys {
		return true, false
	}
	if b.last.IsZero() {
		b.last = now
		b.tokens = float64(burst)
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * refillPerSecond
		if b.tokens > float64(burst) {
			b.tokens = float64(burst)
		}
	}
	b.last = now
	if b.tokens < 1.0 {
		l.buckets[key] = b
		return false, true
	}
	b.tokens -= 1.0
	l.buckets[key] = b
	return true, true
}

type publicEndpointClass string

const (
	publicEndpointClassUnknown      publicEndpointClass = "unknown"
	publicEndpointClassSearch       publicEndpointClass = "search"
	publicEndpointClassSuggest      publicEndpointClass = "suggest"
	publicEndpointClassDiscovery    publicEndpointClass = "discovery"
	publicEndpointClassPersonalized publicEndpointClass = "personalized"
	publicEndpointClassPublicStats  publicEndpointClass = "public_stats"
	publicEndpointClassBatch        publicEndpointClass = "batch"
	publicEndpointClassOpenRanking  publicEndpointClass = "open_ranking"
)

// classifyPublicRequest puts a discovery read that names a viewer in its
// own bucket. The follow-list aggregate is heavier than the shared ranking,
// and a viewer's pages must not spend the anonymous discovery allowance.
func classifyPublicRequest(r *http.Request) publicEndpointClass {
	if r != nil && isOpenRankingRequest(r.Context()) {
		switch r.URL.Path {
		case OpenRankingRankPath, OpenRankingStatsPath:
			return publicEndpointClassOpenRanking
		case OpenRankingSearchPath, OpenRankingFollowersPath, OpenRankingRecommendationsPath:
			return publicEndpointClassSearch
		}
	}
	if r != nil && r.URL != nil && strings.TrimSpace(r.URL.Query().Get("viewer")) != "" && strings.HasPrefix(r.URL.Path, "/api/v1/discovery/") {
		return publicEndpointClassPersonalized
	}
	path := ""
	if r != nil && r.URL != nil {
		path = r.URL.Path
	}
	return classifyPublicEndpoint(path)
}

func classifyPublicEndpoint(path string) publicEndpointClass {
	path = strings.TrimSpace(path)
	switch {
	case path == "/api/v1/search/suggest":
		return publicEndpointClassSuggest
	case path == "/api/v1/search", path == "/api/v1/search/notes", path == "/api/v1/search/profiles":
		return publicEndpointClassSearch
	case strings.HasSuffix(path, "/batch") && (strings.HasPrefix(path, "/api/v1/") || strings.HasPrefix(path, "/primal/v1/")):
		return publicEndpointClassBatch
	case path == "/api/v1/discovery/stats/network",
		path == "/api/v1/discovery/stats/content",
		path == "/api/v1/discovery/stats/relays",
		path == "/api/v1/discovery/network/stats",
		path == "/api/v1/discovery/content/stats",
		strings.HasPrefix(path, "/api/v1/discovery/stats/"),
		path == "/api/v1/discovery/zaps/leaderboard",
		path == "/api/v1/hashtags/emerging",
		strings.HasSuffix(path, "/history") && strings.HasPrefix(path, "/api/v1/hashtags/"),
		strings.HasSuffix(path, "/audience") && strings.HasPrefix(path, "/api/v1/profiles/"),
		strings.HasSuffix(path, "/moderation") && strings.HasPrefix(path, "/api/v1/profiles/"),
		strings.HasSuffix(path, "/health/history") && strings.HasPrefix(path, "/api/v1/relays/"),
		path == "/api/v1/relays/roles",
		path == "/api/v1/relays/rankings",
		path == "/api/v1/relays/capabilities":
		return publicEndpointClassPublicStats
	case path == "/api/v1/relays/optimize",
		path == "/api/v1/relays/verify",
		strings.HasPrefix(path, "/api/v1/profiles/") && (strings.HasSuffix(path, "/relay-config") || strings.HasSuffix(path, "/relay-diagnostics") || strings.HasSuffix(path, "/relay-recommendations")):
		return publicEndpointClassPersonalized
	case strings.HasPrefix(path, "/api/v1/discovery/"),
		strings.HasPrefix(path, "/api/v1/users/") && strings.HasSuffix(path, "/ranked-followers"):
		return publicEndpointClassDiscovery
	default:
		return publicEndpointClassUnknown
	}
}
