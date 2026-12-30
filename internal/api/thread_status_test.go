package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestNativeThreadStatus(t *testing.T) {
	before := surfaceMetrics(t, "thread_focus")
	for _, tc := range []struct {
		name      string
		failure   error
		temporary bool
	}{
		{"capacity", readmodel.ErrFallbackLookupBusy, true},
		{"incomplete", readmodel.ErrFallbackLookupIncomplete, true},
		{"deadline", context.DeadlineExceeded, true},
		{"cancellation", context.Canceled, true},
		{"writer", &readmodel.LookupWriteError{Err: errors.New("private reason"), Stage: "write_admission"}, true},
		{"complete", nil, false},
		{"policy", readmodel.ErrEventWithheld, false},
		{"trust", &readmodel.LookupWriteError{Err: readmodel.ErrLookupTrustExcluded}, false},
		{"retention", &readmodel.LookupWriteError{Err: readmodel.ErrLookupOutsideRetention}, false},
		{"invalid read-through", readmodel.ErrLookupReadThrough, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads, lookups := 0, 0
			handlers := mustNewHandlersWithOptions(t, fakeEventReader{
				getEventRawByIDFn: func(context.Context, string) (json.RawMessage, error) {
					reads++
					return nil, store.ErrNotFound
				},
			}, HandlersOptions{MaxBatchSize: 10, QueryOptions: query.ServiceOptions{ThreadAdmissionEnabled: true,
				GuardedEventLookup: func(ctx context.Context, id string) (json.RawMessage, error) {
					lookups++
					if readmodel.FallbackSurfaceFrom(ctx) != readmodel.FallbackThreadFocus || readmodel.DirectLookupCaller(ctx, "event") != "" || readmodel.AdmissionWorkloadFrom(ctx) != "" {
						t.Fatal("focus must keep its own admission policy")
					}
					if tc.failure == nil {
						return nil, nil
					}
					return json.RawMessage(`{"id":"wrong","kind":1,"content":"private reason"}`), tc.failure
				},
			}})
			cache := NewPublicReadCache(PublicReadCacheConfig{Burst: 10})
			mux := http.NewServeMux()
			mux.Handle("GET /api/v1/threads/{eventId}", cache.Handler(http.HandlerFunc(handlers.GetThread)))
			stack := LogRequests(slog.New(slog.NewTextHandler(io.Discard, nil)), WithGzip(mux))
			for _, suffix := range []string{"", "?lookup_status=explicit", "?lookup_status=invalid", "?lookup_status=explicit", ""} {
				rec := httptest.NewRecorder()
				stack.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/threads/focus"+suffix, nil))
				code, want := 404, "not_found"
				if tc.temporary && suffix == "?lookup_status=explicit" {
					code, want = 503, "lookup_unavailable"
				}
				if rec.Code != code || !strings.Contains(rec.Body.String(), `"code":"`+want+`"`) || strings.Contains(rec.Body.String(), "private reason") {
					t.Errorf("%s status=%d body=%s", suffix, rec.Code, rec.Body.String())
				}
				if tc.temporary && rec.Header().Get("Cache-Control") != "no-store" {
					t.Errorf("%s temporary cache policy=%q", suffix, rec.Header().Get("Cache-Control"))
				}
			}
			if reads != 10 || lookups != 5 {
				t.Fatalf("reads=%d lookups=%d", reads, lookups)
			}
		})
	}

	after := surfaceMetrics(t, "thread_focus")
	for reason, n := range map[string]int{"compatibility_unavailable": 15, "explicit_unavailable": 10, "not_found": 25, "server_error": 0} {
		key := `nostrmash_direct_http_finished_total{result="` + reason + `",surface="thread_focus"}`
		if got := after[key] - before[key]; got != n {
			t.Errorf("%s increment=%d want %d", reason, got, n)
		}
	}
}
