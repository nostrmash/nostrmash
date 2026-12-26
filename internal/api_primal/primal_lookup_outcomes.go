package api_primal

import (
	"context"
	"errors"

	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// Preserve the exact NOTICE strings (and legacy timeout handling) while
// retaining the actual lookup result for metrics.
type primalLookupNotice struct {
	message string
	cause   error
}

func (e *primalLookupNotice) Error() string { return e.message }

func primalLookupOutcome(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, readmodel.ErrDirectLookupUnavailable):
		return "unavailable"
	case errors.Is(err, readmodel.ErrEventWithheld):
		return "policy_miss"
	case query.IsNotFound(err), errors.Is(err, query.ErrThreadEventNotFound):
		return "compatibility_miss"
	default:
		return "error"
	}
}
