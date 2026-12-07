package retention

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/store/retention/retentiondb"
)

type orphanPage struct {
	lastID, subkey   string
	scanned, deleted int64
}

// Commit the cursor with the delete. A failed batch retries the same range,
// and workers sharing a database serialize only on this target's cursor row.
func (s *Retention) scanOrphanPage(ctx context.Context, target, operation string, limit int, scan func(*retentiondb.Queries, string, string) (orphanPage, error)) (int64, bool, error) {
	if s == nil || s.pool == nil || limit <= 0 {
		return 0, false, fmt.Errorf("orphan scan requires a database and positive limit")
	}
	start := time.Now()
	var page orphanPage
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
	return page.deleted, more, nil
}

func (s *Retention) PruneOrphanedSearchDocuments(ctx context.Context, limit int) (int64, bool, error) {
	return s.scanOrphanPage(ctx, "search_documents_orphan", "groom_search_documents_prune", limit, func(q *retentiondb.Queries, id, _ string) (orphanPage, error) {
		r, err := q.ScanOrphanedSearchDocuments(ctx, retentiondb.ScanOrphanedSearchDocumentsParams{LastID: id, RowLimit: int32(limit)})
		return orphanPage{lastID: r.LastID, scanned: r.Scanned, deleted: r.Deleted}, err
	})
}

func (s *Retention) PruneOrphanedAppliedStatDeltas(ctx context.Context, before time.Time, limit int) (int64, bool, error) {
	if before.IsZero() {
		return 0, false, fmt.Errorf("appliedBefore is required")
	}
	return s.scanOrphanPage(ctx, "applied_stat_deltas", "prune_orphaned_applied_stat_deltas", limit, func(q *retentiondb.Queries, id, subkey string) (orphanPage, error) {
		r, err := q.ScanOrphanedAppliedStatDeltas(ctx, retentiondb.ScanOrphanedAppliedStatDeltasParams{LastID: id, LastSubkey: subkey, AppliedBefore: tsz(before.UTC()), RowLimit: int32(limit)})
		return orphanPage{lastID: r.LastID, subkey: r.LastSubkey, scanned: r.Scanned, deleted: r.Deleted}, err
	})
}
