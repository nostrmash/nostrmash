package retention

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/store/retention/retentiondb"
)

// SearchDocsTrimMinBodyChars is the shortest trim length the store accepts.
// idx_search_documents_note_trim (migration 000162) holds only note bodies
// longer than this, so a shorter trim would leave bodies between the two
// lengths untouched.
const SearchDocsTrimMinBodyChars = 280

// TrimSearchDocumentBodies truncates one page of aged note bodies and
// reports whether the pass has more pages. It reads the pages in freshness
// order from the trim index and keeps its position in retention_scan_cursor,
// so a page costs its own rows, not the table. Each page commits on its own,
// which keeps its row locks short: deleting an event deletes its search
// document, and a long trim transaction used to block those deletes.
func (s *Retention) TrimSearchDocumentBodies(
	ctx context.Context,
	freshnessBefore time.Time,
	maxBodyChars int,
	batchLimit int,
) (trimmed int64, more bool, err error) {
	if s == nil || s.pool == nil {
		return 0, false, fmt.Errorf("store is not initialized")
	}
	if freshnessBefore.IsZero() {
		return 0, false, fmt.Errorf("freshnessBefore is required")
	}
	if batchLimit <= 0 {
		return 0, false, fmt.Errorf("batchLimit must be > 0")
	}
	if maxBodyChars < SearchDocsTrimMinBodyChars {
		return 0, false, fmt.Errorf("maxBodyChars must be at least %d, got %d", SearchDocsTrimMinBodyChars, maxBodyChars)
	}

	trimmed, more, err = s.scanCursorPage(ctx, "search_documents_trim", "groom_search_documents_trim", batchLimit,
		searchBodyTrimPage(ctx, freshnessBefore, maxBodyChars, batchLimit))
	if err != nil {
		return 0, false, fmt.Errorf("trim stale search document bodies: %w", err)
	}
	return trimmed, more, nil
}

// RehearseSearchDocumentBodyTrim uses the same indexed batch operation with
// an isolated cursor. Its caller owns the disposable schema and policy fence.
func RehearseSearchDocumentBodyTrim(ctx context.Context, tx pgx.Tx, freshnessBefore time.Time, batchLimit int) (int64, bool, error) {
	if _, err := tx.Exec(ctx, `INSERT INTO retention_scan_cursor(target) VALUES($1) ON CONFLICT DO NOTHING`, rehearsalSearchTrimTarget); err != nil {
		return 0, false, err
	}
	page, more, err := scanCursorPageTx(ctx, tx, retentiondb.New(tx), rehearsalSearchTrimTarget, batchLimit,
		searchBodyTrimPage(ctx, freshnessBefore, SearchDocsTrimMinBodyChars, batchLimit))
	return page.changed, more, err
}

const rehearsalSearchTrimTarget = "lifecycle_search_body_trim"

func ResetRehearsalSearchTrim(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `DELETE FROM retention_scan_cursor WHERE target=$1`, rehearsalSearchTrimTarget)
	return err
}

func searchBodyTrimPage(ctx context.Context, freshnessBefore time.Time, maxBodyChars, batchLimit int) func(*retentiondb.Queries, string, string) (cursorPage, error) {
	return func(q *retentiondb.Queries, id, freshness string) (cursorPage, error) {
		r, err := q.TrimSearchDocumentsPage(ctx, retentiondb.TrimSearchDocumentsPageParams{
			FreshnessBefore: tsz(freshnessBefore.UTC()),
			LastFreshness:   freshness,
			LastID:          id,
			RowLimit:        int32(batchLimit),
			MaxBodyChars:    int32(maxBodyChars),
		})
		return cursorPage{lastID: r.LastID, subkey: r.LastFreshness, scanned: r.Scanned, changed: r.Trimmed}, err
	}
}
