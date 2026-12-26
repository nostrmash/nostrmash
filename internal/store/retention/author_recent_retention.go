package retention

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/store/retention/retentiondb"
)

const authorRecentCapAuthorScanLimit = 5000

// PruneAuthorRecentEvents runs one age batch and one cap page for the storage
// governor. Scheduled retention traverses cap pages until the drain completes.
func (s *Retention) PruneAuthorRecentEvents(
	ctx context.Context,
	olderThan time.Time,
	perAuthorCap, authorBatchLimit, deleteBatchLimit int,
) (int64, error) {
	if perAuthorCap <= 0 || authorBatchLimit <= 0 {
		return 0, fmt.Errorf("perAuthorCap and authorBatchLimit must be > 0")
	}
	ageDeleted, _, err := s.PruneAuthorRecentEventsByAge(ctx, olderThan, deleteBatchLimit)
	if err != nil {
		return 0, err
	}
	touchedSince := time.Now().UTC().Add(-lifecycle.AuthorRecentCapTouchWindow)
	capDeleted, _, _, err := s.PruneAuthorRecentEventsByCap(ctx, touchedSince, "", perAuthorCap, authorBatchLimit, deleteBatchLimit)
	return ageDeleted + capDeleted, err
}

func (s *Retention) PruneAuthorRecentEventsByAge(ctx context.Context, olderThan time.Time, deleteBatchLimit int) (int64, bool, error) {
	if s == nil || s.pool == nil {
		return 0, false, fmt.Errorf("store is not initialized")
	}
	if olderThan.IsZero() || deleteBatchLimit <= 0 {
		return 0, false, fmt.Errorf("olderThan and a positive deleteBatchLimit are required")
	}
	started := time.Now()
	var batch retentiondb.PruneAuthorRecentEventsByAgeRow
	err := s.guardedAuthorRecentDelete(ctx, func(ctx context.Context, _ pgx.Tx, q *retentiondb.Queries) error {
		var err error
		batch, err = q.PruneAuthorRecentEventsByAge(ctx, retentiondb.PruneAuthorRecentEventsByAgeParams{
			CreatedBeforeUnix: olderThan.UTC().Unix(),
			DeleteBatchLimit:  int32(deleteBatchLimit),
		})
		return err
	})
	metrics.ObserveDBOperation("prune_author_recent_events_age", dbResultFromErr(err), time.Since(started))
	if err != nil {
		return 0, false, fmt.Errorf("prune author recent events by age: %w", err)
	}
	return batch.Deleted, batch.More, nil
}

// PruneAuthorRecentEventsByCap scans one page and returns the next cursor and
// whether there is more work. Keep touchedSince fixed during a drain. A retry or
// restart can safely repeat committed pages because the cap is idempotent.
func (s *Retention) PruneAuthorRecentEventsByCap(
	ctx context.Context,
	touchedSince time.Time,
	afterAuthor string,
	perAuthorCap, authorBatchLimit, deleteBatchLimit int,
) (deleted int64, nextAuthor string, more bool, err error) {
	if s == nil || s.pool == nil {
		return 0, "", false, fmt.Errorf("store is not initialized")
	}
	if touchedSince.IsZero() || perAuthorCap <= 0 || authorBatchLimit <= 0 || deleteBatchLimit <= 0 {
		return 0, "", false, fmt.Errorf("touchedSince and positive cap and batch limits are required")
	}

	started := time.Now()
	var page retentiondb.PruneAuthorRecentEventsByCapRow
	err = s.guardedAuthorRecentDelete(ctx, func(ctx context.Context, _ pgx.Tx, q *retentiondb.Queries) error {
		var err error
		page, err = q.PruneAuthorRecentEventsByCap(ctx, retentiondb.PruneAuthorRecentEventsByCapParams{
			AfterAuthor:      afterAuthor,
			TouchedSince:     tsz(touchedSince),
			AuthorScanLimit:  int32(authorRecentCapAuthorScanLimit),
			PerAuthorCap:     int64(perAuthorCap),
			AuthorBatchLimit: int32(authorBatchLimit),
			DeleteBatchLimit: int32(deleteBatchLimit),
		})
		return err
	})
	metrics.ObserveDBOperation("prune_author_recent_events_cap", dbResultFromErr(err), time.Since(started))
	if err != nil {
		return 0, "", false, fmt.Errorf("prune author recent events by cap: %w", err)
	}
	if page.RepeatPage {
		return page.Deleted, afterAuthor, true, nil
	}
	return page.Deleted, page.NextAuthor, page.NextAuthor != "", nil
}
