package api

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestAnonymousNoteBoundary(t *testing.T) {
	before := directMetrics(t)
	path := "/api/v1/notes/key/summary"
	var calls atomic.Int32
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	stack := func(h http.Handler) http.Handler {
		c := NewPublicReadCache(PublicReadCacheConfig{Burst: 5, RatePerSecond: 0.0001})
		return LogRequests(log, WithGzip(c.Handler(h)))
	}
	h := stack(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Query().Get("hit") == "1" {
			_, _ = w.Write([]byte("ok"))
			return
		}
		writeDirectLookupUnavailable(w, r, readmodel.ErrDirectLookupUnavailable, "missing")
	}))
	for i, scenario := range []struct {
		suffix string
		code   int
	}{
		{"", 404}, {"?lookup_status=explicit", 503}, {"", 404}, {"?hit=1", 200}, {"?hit=1", 200}, {"", 429},
	} {
		r := httptest.NewRequest("GET", path+scenario.suffix, nil)
		if i%2 == 0 {
			r.Header.Set("Accept-Encoding", "gzip")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != scenario.code {
			t.Fatalf("case %d status %d", i, w.Code)
		}
		if i < 3 && w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("temporary error may be cached")
		}
		if i == 5 && w.Header().Get("Retry-After") == "" {
			t.Fatal("lost backoff")
		}
		if bytes.Contains(w.Body.Bytes(), []byte("compatibility_unavailable")) || strings.Contains(w.Header().Get("Cache-Control"), "unavailable") {
			t.Fatal("internal marker in body")
		}
	}
	if calls.Load() != 4 {
		t.Fatalf("handler calls %d", calls.Load())
	}
	// Both callers must be accounted for even though only the leader executes.
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		h := stack(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			<-release
			writeDirectLookupUnavailable(w, r, readmodel.ErrDirectLookupUnavailable, "missing")
		}))
		for i := 0; i < 2; i++ {
			go func() {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
				if w.Code != 404 || w.Header().Get("Cache-Control") != "no-store" {
					t.Error("wrong shared response")
				}
			}()
			synctest.Wait()
		}
		close(release)
		synctest.Wait()
	})
	if calls.Load() != 5 {
		t.Fatalf("handler calls %d", calls.Load())
	}
	after := directMetrics(t)
	for _, source := range []string{"cache", "flight"} {
		key := `nostrmash_direct_http_reuse_total{source="` + source + `",surface="note_summary"}`
		if got := after[key] - before[key]; got != 1 {
			t.Errorf("%s increment=%d want 1", key, got)
		}
	}
	for reason, n := range map[string]int{"compatibility_unavailable": 4, "explicit_unavailable": 1, "success": 2, "rate_limit": 1, "not_found": 0, "server_error": 0, "other_429": 0} {
		key := "nostrmash_direct_http_finished_total{result=\"" + reason + "\",surface=\"note_summary\"}"
		if got := after[key] - before[key]; got != n {
			t.Errorf("%s increment=%d want %d", reason, got, n)
		}
	}
}
