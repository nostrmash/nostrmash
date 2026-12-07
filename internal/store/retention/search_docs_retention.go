package retention

import (
	"context"
	"fmt"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/store/retention/retentiondb"
)

// TrimSearchDocumentBodies truncates aged note bodies in bounded batches.
func (s *Retention) TrimSearchDocumentBodies(
	ctx context.Context,
	freshnessBefore time.Time,
	maxBodyChars int,
	batchLimit int,
) (trimmed int64, err error) {
	if s == nil || s.pool == nil {
		return 0, fmt.Errorf("store is not initialized")
	}
	if freshnessBefore.IsZero() {
		return 0, fmt.Errorf("freshnessBefore is required")
	}
	if maxBodyChars <= 0 || batchLimit <= 0 {
		return 0, fmt.Errorf("maxBodyChars and batchLimit must be > 0")
	}

	trimStarted := time.Now()
	err = s.guarded(ctx, func(q *retentiondb.Queries) error {
		var err error
		trimmed, err = q.GroomSearchDocumentsTrim(ctx, retentiondb.GroomSearchDocumentsTrimParams{
			MaxBodyChars:    int32(maxBodyChars),
			FreshnessBefore: tsz(freshnessBefore.UTC()),
			RowLimit:        int32(batchLimit),
		})
		return err
	})
	metrics.ObserveDBOperation("groom_search_documents_trim", dbResultFromErr(err), time.Since(trimStarted))
	if err != nil {
		return 0, fmt.Errorf("trim stale search document bodies: %w", err)
	}

	return trimmed, nil
}
