package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
)

type scriptedAcquirer struct {
	delay time.Duration
	err   error
	calls int
}

func (s *scriptedAcquirer) Acquire(ctx context.Context) (func(), error) {
	s.calls++
	if s.delay > 0 {
		timer := time.NewTimer(s.delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	if s.err != nil {
		return nil, s.err
	}
	return func() {}, nil
}

func TestWithDBAcquireBudget_ServesWhenAConnectionIsFree(t *testing.T) {
	acquirer := &scriptedAcquirer{}
	var served bool
	handler := withDBAcquireBudget(acquirer, 200*time.Millisecond, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		served = true
		w.WriteHeader(http.StatusNoContent)
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/events/abc", nil))
	if !served || rec.Code != http.StatusNoContent {
		t.Fatalf("expected the handler to run, served=%v status=%d", served, rec.Code)
	}
	if acquirer.calls != 1 {
		t.Fatalf("expected one checkout, got %d", acquirer.calls)
	}
}

func TestWithDBAcquireBudget_RejectsWhenThePoolStaysBusy(t *testing.T) {
	acquirer := &scriptedAcquirer{delay: time.Second, err: context.DeadlineExceeded}
	var served bool
	handler := withDBAcquireBudget(acquirer, 30*time.Millisecond, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		served = true
		w.WriteHeader(http.StatusNoContent)
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/profiles/abc", nil))
	if served {
		t.Fatal("handler ran after the acquire budget expired")
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if rec.Header().Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q, want 1", rec.Header().Get("Retry-After"))
	}
}

func TestWithDBAcquireBudget_SkipsHealth(t *testing.T) {
	acquirer := &scriptedAcquirer{err: errors.New("should not be called")}
	handler := withDBAcquireBudget(acquirer, 20*time.Millisecond, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", rec.Code)
	}
	if acquirer.calls != 0 {
		t.Fatalf("health checked out a connection %d times", acquirer.calls)
	}
}

func TestDirectLookupHTTPRejectionsKeepMiddlewareReasonsSeparate(t *testing.T) {
	pool := &scriptedAcquirer{err: context.DeadlineExceeded}
	mux := withDBAcquireBudget(pool, 20*time.Millisecond, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("refused request reached the handler")
	}))
	limited := WithHTTPRateLimit(HTTPRateLimitOptions{DefaultRPM: 1, DefaultBurst: 1}, mux)
	for i, expected := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests, http.StatusTooManyRequests} {
		path := "/api/v1/notes/private-event-placeholder/summary"
		if i == 2 {
			path = "/api/v1/notes/private-event-placeholder/ancestors"
		}
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-NostrMash-Client", "web")
		rec := httptest.NewRecorder()
		limited.ServeHTTP(rec, req)
		if rec.Code != expected {
			t.Fatalf("request %d returned %d, want %d", i, rec.Code, expected)
		}
	}
	if pool.calls != 1 {
		t.Fatalf("pooled checkout attempts = %d, want 1", pool.calls)
	}
	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricLines := []string{}
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if strings.HasPrefix(line, `nostrmash_direct_lookup_http_rejections_total{caller="nostrmash_web"`) {
			metricLines = append(metricLines, line)
		}
	}
	if len(metricLines) != 2 || !strings.Contains(metricLines[0], `reason="db_acquire",surface="note_summary"}`) ||
		!strings.Contains(metricLines[1], `reason="rate_limit",surface="note_summary"}`) {
		t.Fatalf("unexpected web lookup middleware metrics: %v", metricLines)
	}
}
