package hydration

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type captureSummaryRequest func(*http.Request) (*http.Response, error)

func (f captureSummaryRequest) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestSummaryBudgetOptIn(t *testing.T) {
	for _, tc := range []struct {
		name     string
		surface  readmodel.FallbackSurface
		workload readmodel.AdmissionWorkload
		limit    time.Duration
		want     bool
	}{
		{"summary", readmodel.FallbackNoteSummary, readmodel.AdmissionPrimaryNote, 2 * time.Second, true},
		{"short", readmodel.FallbackNoteSummary, readmodel.AdmissionPrimaryNote, 750 * time.Millisecond, true},
		{"long", readmodel.FallbackNoteSummary, readmodel.AdmissionPrimaryNote, 5 * time.Second, false},
		{"exact", readmodel.FallbackEventByID, readmodel.AdmissionPrimaryNote, 2 * time.Second, false},
		{"deferred", readmodel.FallbackNoteSummary, readmodel.AdmissionDeferredNote, 2 * time.Second, false},
		{"other", readmodel.FallbackNoteSummary, readmodel.AdmissionOtherNote, 2 * time.Second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &ProfileAdmissionClient{slot: make(chan struct{}, 1), client: &http.Client{Transport: captureSummaryRequest(func(req *http.Request) (*http.Response, error) {
				value := req.Header.Get(summaryBudgetHeader)
				if (value == "at-most-2s") != tc.want || (!tc.want && value != "") {
					t.Errorf("budget %q", value)
				}
				return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
			})}}
			ctx, cancel := context.WithTimeout(readmodel.WithFallbackSurface(t.Context(), tc.surface), tc.limit)
			defer cancel()
			ack, err := client.AdmitFallbackNote(readmodel.WithAdmissionWorkload(ctx, tc.workload), "id", []readmodel.RelayEventObservation{{RawJSON: json.RawMessage("{}")}})
			if err != nil || !ack.Present || ack.Inserted {
				t.Fatalf("unexpected result %+v %v", ack, err)
			}
		})
	}
}

func TestSummaryBudgetOnlyDeclinesAndChargesQuota(t *testing.T) {
	var count, held int
	handler := lookupAdmissionHandler(make(chan struct{}, 1), &receiptWindow{interval: time.Hour}, func(ctx context.Context, o EventObservation) error {
		count++
		if readmodel.FallbackSurfaceFrom(ctx) == readmodel.FallbackNoteSummary {
			held++
			return ErrSummaryLeaseHeld
		}
		return nil
	}, func(o EventObservation) int { return len(o.Receipt.RawJSON) })
	for i, values := range [][]string{nil, {"at-most-2s", "at-most-2s"}, {"at-most-2s"}, {"at-most-2s"}} {
		req := httptest.NewRequest(http.MethodPost, "/event", strings.NewReader(`{"EventID":"id","Receipt":{"RawJSON":{}}}`))
		req.Header.Set(admissionWorkloadHeader, string(readmodel.AdmissionPrimaryNote))
		for _, v := range values {
			req.Header.Add(summaryBudgetHeader, v)
		}
		w := httptest.NewRecorder()
		handler(w, req)
		res := w.Result()
		_ = res.Body.Close()
		err := admissionResponseError(res)
		if i < 2 && err != nil {
			t.Fatalf("legacy or invalid hint: %v", err)
		}
		if i == 2 && (res.StatusCode != http.StatusServiceUnavailable || !errors.Is(err, ErrSummaryLeaseHeld)) {
			t.Fatalf("refusal %d, %v", res.StatusCode, err)
		}
		if i == 3 && res.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("quota %d", res.StatusCode)
		}
	}
	if count != 3 || held != 1 {
		t.Fatalf("writer saw %d receipts and %d hints", count, held)
	}
}
