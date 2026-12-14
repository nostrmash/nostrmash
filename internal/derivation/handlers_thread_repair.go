package derivation

import (
	"context"
	"fmt"
	"strings"

	"github.com/nostrmash/nostrmash/internal/lifecycle"

	"github.com/jackc/pgx/v5"
)

func (h *Handlers) RepairUnresolvedReferences(ctx context.Context, eventID string) error {
	if h == nil || h.pool == nil {
		return fmt.Errorf("handlers are not initialized")
	}
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return fmt.Errorf("event id is required")
	}

	tx, err := lifecycle.BeginServingTx(ctx, h.pool)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if h.crawlAdmission {
		if err := lockMissingThreadReferencesTx(ctx, tx, []string{eventID}); err != nil {
			return err
		}
		var pending bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM unresolved_thread_references WHERE missing_event_id = $1)
		`, eventID).Scan(&pending); err != nil {
			return fmt.Errorf("check first-import unresolved references: %w", err)
		}
		if pending {
			return ErrContactCrawlImportDeferred
		}
		return tx.Commit(ctx)
	}

	rows, err := tx.Query(ctx, `
		SELECT DISTINCT source_event_id
		FROM unresolved_thread_references
		WHERE missing_event_id = $1
		ORDER BY source_event_id ASC
	`, eventID)
	if err != nil {
		return fmt.Errorf("query unresolved references for repair: %w", err)
	}
	defer rows.Close()

	sourceEventIDs := make([]string, 0)
	for rows.Next() {
		var sourceEventID string
		if err := rows.Scan(&sourceEventID); err != nil {
			return fmt.Errorf("scan unresolved reference source event: %w", err)
		}
		sourceEventIDs = append(sourceEventIDs, sourceEventID)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read unresolved references for repair: %w", err)
	}
	rows.Close()
	for _, sourceEventID := range sourceEventIDs {
		if err := enqueueDerivationJobTx(ctx, tx, JobTypeUpdateThreadProjection, sourceEventID, "repair:"+eventID); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit repair unresolved references tx: %w", err)
	}
	return nil
}

// The first-import transaction reserves zero thread repairs. Coordinate the
// absent-reference check with the notes that can insert one, so an unresolved
// reference cannot be hidden behind its commit. Already-present parent/root
// references take no additional lock in the ordinary projection path.
func lockMissingThreadReferencesTx(ctx context.Context, tx pgx.Tx, eventIDs []string) error {
	_, err := tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock(lock_key)
		FROM (
		    SELECT DISTINCT hashtextextended('thread-missing:' || event_id, 0) AS lock_key
		    FROM unnest($1::text[]) AS refs(event_id)
		    ORDER BY lock_key
		) locks
	`, eventIDs)
	if err != nil {
		return fmt.Errorf("lock missing thread references: %w", err)
	}
	return nil
}
