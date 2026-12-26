package relaylookup

import (
	"context"
	"errors"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// Observe the outcome consumed by this waiter. A shared lookup can outlive
// an individual caller. This is separate from network or persistence work.
func observeWaiter(entity, role string, found bool, err error, callerDone bool) {
	result := "miss"
	switch {
	case found:
		result = "hit"
	case errors.Is(err, context.Canceled):
		result = "work_canceled"
		if callerDone {
			result = "waiter_canceled"
		}
	case errors.Is(err, context.DeadlineExceeded):
		result = "work_timeout"
		if callerDone {
			result = "waiter_deadline"
		}
	case errors.Is(err, readmodel.ErrFallbackLookupBusy):
		result = "busy"
	case errors.Is(err, readmodel.ErrFallbackLookupIncomplete):
		result = "incomplete"
	case err != nil:
		result = "error"
	}
	metrics.RecordRelayWaiter(entity, role, result)
}
