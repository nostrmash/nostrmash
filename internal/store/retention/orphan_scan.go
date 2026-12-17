package retention

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/store/retention/retentiondb"
)

// cursorPage is one keyset page of a retention scan: where it stopped, how
// many rows it read, and how many of those it deleted or rewrote.
type cursorPage struct {
	lastID, subkey   string
	scanned, changed int64
}

// Commit the cursor with the page's writes. A failed batch retries the same
// range, and workers sharing a database serialize only on this target's
// cursor row. A short page ends the pass and resets the cursor.
func (s *Retention) scanCursorPage(ctx context.Context, target, operation string, limit int, scan func(*retentiondb.Queries, string, string) (cursorPage, error)) (int64, bool, error) {
	if s == nil || s.pool == nil || limit <= 0 {
		return 0, false, fmt.Errorf("retention scan requires a database and positive limit")
	}
	start := time.Now()
	var page cursorPage
	var more bool
	err := s.guardedWithTx(ctx, func(tx pgx.Tx, q *retentiondb.Queries) error {
		var id, subkey string
		if err := tx.QueryRow(ctx, `SELECT last_id,last_subkey FROM retention_scan_cursor WHERE target=$1 FOR UPDATE`, target).Scan(&id, &subkey); err != nil {
			return err
		}
		var err error
		page, err = scan(q, id, subkey)
		if err != nil {
			return err
		}
		more = page.scanned == int64(limit)
		if !more {
			page.lastID, page.subkey = "", ""
		}
		_, err = tx.Exec(ctx, `UPDATE retention_scan_cursor SET last_id=$2,last_subkey=$3 WHERE target=$1`, target, page.lastID, page.subkey)
		return err
	})
	metrics.ObserveDBOperation(operation, dbResultFromErr(err), time.Since(start))
	if err != nil {
		return 0, false, fmt.Errorf("scan %s: %w", target, err)
	}
	metrics.ObserveCommittedRetentionScan(target, page.scanned, page.changed, !more)
	return page.changed, more, nil
}

func (s *Retention) PruneOrphanedSearchDocuments(ctx context.Context, limit int) (int64, bool, error) {
	return s.scanCursorPage(ctx, "search_documents_orphan", "groom_search_documents_prune", limit, func(q *retentiondb.Queries, id, _ string) (cursorPage, error) {
		r, err := q.ScanOrphanedSearchDocuments(ctx, retentiondb.ScanOrphanedSearchDocumentsParams{LastID: id, RowLimit: int32(limit)})
		return cursorPage{lastID: r.LastID, scanned: r.Scanned, changed: r.Deleted}, err
	})
}

func (s *Retention) PruneOrphanedAppliedStatDeltas(ctx context.Context, before time.Time, limit int) (int64, bool, error) {
	return s.scanAppliedStatDeltas(ctx, before, before, limit)
}

// PruneOrphanedAppliedStatDeltasWithCounterHorizon is an isolated review
// candidate. It preserves recently applied orphan receipts for the two
// carried observation counters. No scheduled production job calls it.
func (s *Retention) PruneOrphanedAppliedStatDeltasWithCounterHorizon(ctx context.Context, before, observedAt time.Time, limit int) (int64, bool, error) {
	if observedAt.IsZero() || before.After(observedAt) {
		return 0, false, fmt.Errorf("invalid correction horizon clocks")
	}
	return s.scanAppliedStatDeltas(ctx, before, observedAt.UTC().AddDate(0, 0, -35), limit)
}

func (s *Retention) scanAppliedStatDeltas(ctx context.Context, before, retainCounterAfter time.Time, limit int) (int64, bool, error) {
	if before.IsZero() {
		return 0, false, fmt.Errorf("appliedBefore is required")
	}
	return s.scanCursorPage(ctx, "applied_stat_deltas", "prune_orphaned_applied_stat_deltas", limit, func(q *retentiondb.Queries, id, subkey string) (cursorPage, error) {
		r, err := q.ScanOrphanedAppliedStatDeltas(ctx, retentiondb.ScanOrphanedAppliedStatDeltasParams{
			LastID: id, LastSubkey: subkey, AppliedBefore: tsz(before.UTC()), RowLimit: int32(limit),
			RetainCounterAfter: tsz(retainCounterAfter.UTC()),
		})
		return cursorPage{lastID: r.LastID, subkey: r.LastSubkey, scanned: r.Scanned, changed: r.Deleted}, err
	})
}
