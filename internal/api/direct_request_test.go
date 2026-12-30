package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func directMetrics(t *testing.T) map[string]int {
	t.Helper()
	return surfaceMetrics(t, "note_summary")
}

func surfaceMetrics(t *testing.T, surface string) map[string]int {
	t.Helper()
	r := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
	result := map[string]int{}
	for _, line := range strings.Split(r.Body.String(), "\n") {
		if !strings.HasPrefix(line, "nostrmash_direct_http_") || !strings.Contains(line, "surface=\""+surface+"\"") {
			continue
		}
		f := strings.Fields(line)
		value, err := strconv.Atoi(f[1])
		if err != nil {
			t.Fatal(err)
		}
		result[f[0]] = value
	}
	return result
}

func TestDirectBoundaryConservesRequests(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	before := directMetrics(t)
	path := "/api/v1/notes/private-key/summary"
	serve := func(r *http.Request, next http.Handler) {
		LogRequests(log, next).ServeHTTP(httptest.NewRecorder(), r)
	}
	req := func() *http.Request { return httptest.NewRequest("GET", path, nil) }
	compatibility := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeDirectLookupUnavailable(w, r, readmodel.ErrDirectLookupUnavailable, "missing")
	})
	compressed := req()
	compressed.Header.Set("Accept-Encoding", "gzip")
	serve(compressed, WithGzip(compatibility))
	serve(httptest.NewRequest("GET", path+"?lookup_status=explicit", nil), compatibility)
	serve(req(), http.NotFoundHandler())
	serve(req(), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		w.WriteHeader(500)
	}))
	pool := &scriptedAcquirer{err: context.DeadlineExceeded}
	db := withDBAcquireBudget(pool, time.Second, http.NotFoundHandler())
	h := WithHTTPRateLimit(HTTPRateLimitOptions{DefaultRPM: 1, DefaultBurst: 1}, db)
	serve(req(), h)
	serve(req(), h)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	serve(req().WithContext(ctx), db)
	deadline, stop := context.WithDeadline(t.Context(), time.Now().Add(-1*time.Second))
	defer stop()
	serve(req().WithContext(deadline), db)
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic was swallowed")
			}
		}()
		serve(req(), http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("fixture") }))
	}()
	serve(httptest.NewRequest("POST", path, nil), compatibility)
	serve(httptest.NewRequest("GET", path+"/x", nil), compatibility)
	after := directMetrics(t)
	want := []string{"db_acquire", "rate_limit", "compatibility_unavailable", "explicit_unavailable", "not_found", "success", "canceled", "deadline", "panic"}
	for _, reason := range want {
		k := "nostrmash_direct_http_finished_total{result=\"" + reason + "\",surface=\"note_summary\"}"
		if after[k]-before[k] != 1 {
			t.Errorf("%s increment=%d", reason, after[k]-before[k])
		}
	}
	for k, n := range map[string]int{"started_total": len(want), "in_flight": 0} {
		key := "nostrmash_direct_http_" + k + "{surface=\"note_summary\"}"
		if after[key]-before[key] != n {
			t.Errorf("%s delta=%d", k, after[key]-before[key])
		}
	}
	for key := range after {
		if strings.Contains(key, "private-key") {
			t.Fatal("private label")
		}
	}
}

func BenchmarkNativeBoundary(b *testing.B) {
	h := LogRequests(slog.New(slog.NewTextHandler(io.Discard, nil)), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }))
	r := httptest.NewRequest("GET", "/api/v1/notes/key/summary", nil)
	b.ReportAllocs()
	for b.Loop() {
		h.ServeHTTP(httptest.NewRecorder(), r)
	}
}

type shortDirectWrite struct {
	*httptest.ResponseRecorder
}

func (shortDirectWrite) Write([]byte) (int, error) { return 0, io.ErrShortWrite }

func TestNativeShapesAndTerminalWrites(t *testing.T) {
	for _, tt := range []struct{ method, path, want string }{
		{"GET", "events/123?lookup_status=explicit", "event_by_id"},
		{"GET", "profiles/123", "profile_by_pubkey"},
		{"GET", "notes/123/summary", "note_summary"},
		{"GET", "users/123/summary", "profile_summary"},
		{"GET", "threads/123?lookup_status=explicit", "thread_focus"},
		{"GET", "threads/123/activity", ""},
		{"GET", "threads/123/summary", ""},
		{"HEAD", "notes/123/summary", ""},
		{"POST", "profiles/batch", ""},
		{"POST", "events/batch", ""},
		{"GET", "profiles/123/audience", ""},
		{"GET", "profiles//audience", ""},
		{"GET", "profiles/a%2Fb", ""},
		{"GET", "events/123/replies", ""},
		{"GET", "notes/123/summary/", ""},
	} {
		r := httptest.NewRequest(tt.method, "/api/v1/"+tt.path, nil)
		if got := directLookupShape(r); string(got) != tt.want {
			t.Errorf("%s %s shape = %q", tt.method, tt.path, got)
		}
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	before := directMetrics(t)
	h := LogRequests(log, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("fixture"))
	}))
	h.ServeHTTP(shortDirectWrite{httptest.NewRecorder()}, httptest.NewRequest("GET", "/api/v1/notes/x/summary", nil))
	vals := directMetrics(t)
	key := "nostrmash_direct_http_finished_total{result=\"write_failure\",surface=\"note_summary\"}"
	// 15 terminal reasons, starts, in-flight and the two anonymous reuse counters.
	if len(vals) != 19 || vals[key]-before[key] != 1 {
		t.Errorf("series=%d write failures=%d", len(vals), vals[key]-before[key])
	}
}
