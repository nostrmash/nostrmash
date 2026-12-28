package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestConversationErrorEvidence(t *testing.T) {
	active := context.Background()
	canceled, cancel := context.WithCancel(active)
	cancel()
	expired, stop := context.WithDeadline(active, time.Unix(1, 0))
	defer stop()
	pg := &pgconn.PgError{Code: "private-code", Message: "private-detail"}
	for _, tc := range []struct {
		name                       string
		ctx                        context.Context
		err                        error
		state                      string
		cancel, deadline, postgres bool
	}{
		{"request ended during read", canceled, fmt.Errorf("private: %w", context.Canceled), "canceled", true, false, false},
		{"child deadline", active, fmt.Errorf("private: %w", context.DeadlineExceeded), "active", false, true, false},
		{"request deadline with server error", expired, pg, "deadline", false, false, true},
		{"joined causes", active, errors.Join(context.Canceled, context.DeadlineExceeded, pg), "active", true, true, true},
		{"unrelated cancellation", canceled, errors.New("private context canceled"), "canceled", false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			base := slog.New(slog.NewJSONHandler(&buf, nil))
			log := conversationErrorLog(tc.ctx, base, "thread_read", tc.err)
			w := httptest.NewRecorder()
			writeErrorWithLogger(tc.ctx, w, http.StatusInternalServerError, "internal_error", "internal server error", log)
			var row map[string]any
			if err := json.Unmarshal(buf.Bytes(), &row); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(buf.String(), "private") || row["msg"] != "api_error_response" ||
				row["read_stage"] != "thread_read" || row["request_state"] != tc.state ||
				row["error_canceled"] != tc.cancel || row["error_deadline"] != tc.deadline ||
				row["error_postgres"] != tc.postgres || row["status"] != float64(500) {
				t.Fatalf("unexpected error evidence: %v", row)
			}
			buf.Reset()
			writeErrorWithLogger(tc.ctx, httptest.NewRecorder(), 404, "not_found", "not found", base)
			if strings.Contains(buf.String(), "read_stage") || strings.Contains(buf.String(), "request_state") {
				t.Fatal("diagnostics leaked to the next response")
			}
		})
	}
}

func TestConversationErrorWire(t *testing.T) {
	failure := func(context.Context, string) (json.RawMessage, error) {
		return nil, fmt.Errorf("private: %w", context.Canceled)
	}
	reader := fakeEventReader{getEventRawByIDFn: failure}
	reader.eventComments = func(context.Context, string, int) ([]json.RawMessage, error) { return nil, errors.New("private") }
	h := mustNewHandlers(t, reader, 10)
	for _, tc := range []struct {
		param string
		serve http.HandlerFunc
	}{{"eventId", h.GetThread}, {"id", h.GetEventComments}} {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
		r.SetPathValue(tc.param, strings.Repeat("a", 64))
		got, want := httptest.NewRecorder(), httptest.NewRecorder()
		tc.serve(got, r)
		writeError(ctx, want, http.StatusInternalServerError, "internal_error", "internal server error")
		if got.Code != want.Code || got.Body.String() != want.Body.String() || got.Header().Get("Content-Type") != want.Header().Get("Content-Type") {
			t.Fatalf("unexpected %s response: %d %s", tc.param, got.Code, got.Body)
		}
	}
}
