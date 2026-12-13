package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/trust"
)

type interactionComparisonAdminStub struct {
	fakeAdminService
	err error
}

func (s interactionComparisonAdminStub) GetTrustInteractionRankComparison(context.Context, int, bool) (trust.InteractionRankComparison, error) {
	return trust.InteractionRankComparison{}, s.err
}

func TestAdminInteractionComparisonReportsUnavailable(t *testing.T) {
	for _, test := range []struct {
		name, code string
		err        error
	}{
		{"budget", "interaction_comparison_budget", trust.ErrInteractionComparisonBudget},
		{"busy", "interaction_comparison_busy", trust.ErrInteractionComparisonBusy},
		{"deadline", "interaction_comparison_timeout", context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler := NewAdminHandlers(interactionComparisonAdminStub{err: test.err})
			rec := httptest.NewRecorder()
			handler.GetTrustInteractionRankComparison(rec, httptest.NewRequest(http.MethodGet, "/admin/v1/trust/interaction-rank-comparison?refresh=true", nil))
			if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), test.code) {
				t.Fatalf("got %d %s, expected unavailable with %s", rec.Code, rec.Body.String(), test.code)
			}
		})
	}
}
