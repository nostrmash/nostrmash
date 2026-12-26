package api

import (
	"container/list"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const (
	defaultPublicReadCacheTTL      = 60 * time.Second
	defaultPublicReadCacheEntries  = 2048
	defaultPublicReadCacheBody     = 512 * 1024
	defaultPublicReadRatePerSecond = 40
	defaultPublicReadRateBurst     = 80
)

// PublicReadCacheConfig bounds the anonymous note-page cache. Those routes
// are fetched once per note by clients that walk threads, and the responses
// do not depend on the caller.
type PublicReadCacheConfig struct {
	TTL           time.Duration
	MaxEntries    int
	MaxBodyBytes  int
	RatePerSecond float64
	Burst         int
}

// PublicReadCache stores successful anonymous GET responses and caps how
// fast one client address can call the wrapped routes.
type PublicReadCache struct {
	ttl        time.Duration
	maxEntries int
	maxBody    int
	rate       float64
	burst      float64

	mu      sync.Mutex
	items   map[string]*list.Element
	order   list.List
	buckets map[string]publicReadBucket
	flight  singleflight.Group
}

type publicReadItem struct {
	key   string
	entry publicReadEntry
}

type publicReadEntry struct {
	reason       string
	cacheControl string
	status       int
	contentType  string
	body         []byte
	expires      time.Time
}

type publicReadBucket struct {
	tokens  float64
	updated time.Time
}

func NewPublicReadCache(cfg PublicReadCacheConfig) *PublicReadCache {
	if cfg.TTL <= 0 {
		cfg.TTL = defaultPublicReadCacheTTL
	}
	if cfg.MaxEntries <= 0 {
		cfg.MaxEntries = defaultPublicReadCacheEntries
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultPublicReadCacheBody
	}
	if cfg.RatePerSecond <= 0 {
		cfg.RatePerSecond = defaultPublicReadRatePerSecond
	}
	if cfg.Burst <= 0 {
		cfg.Burst = defaultPublicReadRateBurst
	}
	return &PublicReadCache{
		ttl:        cfg.TTL,
		maxEntries: cfg.MaxEntries,
		maxBody:    cfg.MaxBodyBytes,
		rate:       cfg.RatePerSecond,
		burst:      float64(cfg.Burst),
		items:      map[string]*list.Element{},
		buckets:    map[string]publicReadBucket{},
	}
}

func (c *PublicReadCache) Handler(next http.Handler) http.Handler {
	if c == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || requestCarriesIdentity(r) {
			next.ServeHTTP(w, r)
			return
		}
		if !c.allow(clientAddress(r), time.Now()) {
			recordDirectLookupHTTPRejection(w, r, "public_read_rate_limit")
			w.Header().Set("Content-Type", "application/json")
			setRateLimitRetryAfter(w, 1/c.rate)
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"code":"rate_limited","message":"too many requests"}}` + "\n"))
			return
		}
		key := r.URL.RequestURI()
		if entry, ok := c.get(key, time.Now()); ok {
			observeNoteReuse(r, false)
			writePublicReadEntry(w, entry, c.ttl)
			return
		}
		// Do reports shared=true for the leader too. Only callers whose
		// closure did not run received another caller's result.
		leader := false
		shared, _, _ := c.flight.Do(key, func() (any, error) {
			leader = true
			if entry, ok := c.get(key, time.Now()); ok {
				observeNoteReuse(r, false)
				return entry, nil
			}
			captured := &publicReadCapture{header: make(http.Header)}
			next.ServeHTTP(captured, r)
			entry := publicReadEntry{
				status:       captured.statusCode(),
				reason:       captured.reason,
				contentType:  captured.header.Get("Content-Type"),
				body:         captured.body,
				cacheControl: strings.Join(captured.header.Values("Cache-Control"), ", "),
			}
			if entry.cacheControl == "" && entry.status == http.StatusOK && len(entry.body) > 0 && len(entry.body) <= c.maxBody {
				entry.expires = time.Now().Add(c.ttl)
				c.set(key, entry)
			}
			return entry, nil
		})
		if !leader {
			observeNoteReuse(r, true)
		}
		writePublicReadEntry(w, shared.(publicReadEntry), c.ttl)
	})
}

func (c *PublicReadCache) get(key string, now time.Time) (publicReadEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	element := c.items[key]
	if element == nil {
		return publicReadEntry{}, false
	}
	entry := element.Value.(*publicReadItem).entry
	if !entry.expires.After(now) {
		return publicReadEntry{}, false
	}
	return entry, true
}

func (c *PublicReadCache) set(key string, entry publicReadEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	element := c.items[key]
	if element == nil {
		if len(c.items) < c.maxEntries {
			c.items[key] = c.order.PushBack(&publicReadItem{key: key, entry: entry})
			return
		}
		element = c.order.Front()
		delete(c.items, element.Value.(*publicReadItem).key)
		c.items[key] = element
	}
	*element.Value.(*publicReadItem) = publicReadItem{key: key, entry: entry}
	c.order.MoveToBack(element)
}

func (c *PublicReadCache) allow(addr string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.buckets) > 4096 {
		c.buckets = map[string]publicReadBucket{}
	}
	bucket := c.buckets[addr]
	if bucket.updated.IsZero() {
		bucket.tokens = c.burst
	} else {
		bucket.tokens += now.Sub(bucket.updated).Seconds() * c.rate
		if bucket.tokens > c.burst {
			bucket.tokens = c.burst
		}
	}
	bucket.updated = now
	if bucket.tokens < 1 {
		c.buckets[addr] = bucket
		return false
	}
	bucket.tokens--
	c.buckets[addr] = bucket
	return true
}

func observeNoteReuse(r *http.Request, joined bool) {
	if directLookupShape(r) == readmodel.FallbackNoteSummary {
		metrics.ObserveNoteSummaryReuse(joined)
	}
}

func writePublicReadEntry(w http.ResponseWriter, entry publicReadEntry, ttl time.Duration) {
	if entry.reason != "" {
		markDirectOutcome(w, entry.reason)
	}
	if entry.contentType != "" {
		w.Header().Set("Content-Type", entry.contentType)
	}
	if entry.cacheControl != "" {
		w.Header().Set("Cache-Control", entry.cacheControl)
	} else if entry.status == http.StatusOK {
		w.Header().Set("Cache-Control", "public, max-age="+itoa(int(ttl.Seconds())))
	}
	status := entry.status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(entry.body)
}

func requestCarriesIdentity(r *http.Request) bool {
	if strings.TrimSpace(r.Header.Get("Authorization")) != "" {
		return true
	}
	return len(r.Cookies()) > 0
}

func clientAddress(r *http.Request) string {
	if ip := strings.TrimSpace(r.Header.Get("CF-Connecting-IP")); ip != "" {
		return ip
	}
	if forwarded := r.Header.Get("X-Forwarded-For"); forwarded != "" {
		return strings.TrimSpace(strings.Split(forwarded, ",")[0])
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func itoa(n int) string {
	if n <= 0 {
		return "0"
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

type publicReadCapture struct {
	reason string
	header http.Header
	status int
	body   []byte
}

func (c *publicReadCapture) Header() http.Header { return c.header }

func (c *publicReadCapture) WriteHeader(status int) {
	if c.status == 0 {
		c.status = status
	}
}

func (c *publicReadCapture) Write(p []byte) (int, error) {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	c.body = append(c.body, p...)
	return len(p), nil
}

func (c *publicReadCapture) statusCode() int {
	if c.status == 0 {
		return http.StatusOK
	}
	return c.status
}
