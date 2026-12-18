package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

type LifecycleExpiryTrial struct {
	Next               retention.LifecycleCursor
	Examined           int
	Expired            int64
	ClosedBefore       int64
	ProtectedByReason  map[string]int
	ProtectedJSONBytes int64
}

// ExpireKind1 exercises the delete, cleanup triggers and admission fence on
// a disposable generation. The trial keeps tagged and effect-bearing notes
// and requires explicit, complete custody for the fixture.
func (r *LifecycleRehearsal) ExpireKind1(ctx context.Context, asOf time.Time, after retention.LifecycleCursor, limit int) (LifecycleExpiryTrial, error) {
	var result LifecycleExpiryTrial
	if asOf.IsZero() || asOf.After(time.Now()) || limit < 1 || limit > 32 {
		return result, errors.New("lifecycle expiry requires a past observation and a page of at most 32 rows")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err := pgx.BeginTxFunc(ctx, r.store.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout='1500ms';
			SET LOCAL lock_timeout='150ms'; SET LOCAL temp_file_limit=0;
			SET LOCAL max_parallel_workers_per_gather=0`); err != nil {
			return err
		}
		owner, err := r.readGeneration(ctx, tx, true)
		if err != nil {
			return err
		}
		result.ClosedBefore = owner.closedBefore
		horizon := r.policy.Retention[lifecycle.Canonical]
		if horizon.Mode != lifecycle.Finite {
			return nil
		}
		if !owner.custody {
			return errors.New("lifecycle expiry requires complete rehearsal custody")
		}
		req := retention.LifecyclePreviewRequest{Generation: r.policy.Generation,
			AsOf: asOf.UTC().Truncate(time.Second), Days: *horizon.Days,
			Limit: limit, After: after, ProtectedIDs: owner.pins}
		rows, cutoff, err := retention.ScanLifecycleCandidates(ctx, tx, req)
		if err != nil {
			return err
		}
		ids := make([]string, 0, len(rows))
		result.Examined = len(rows)
		result.ProtectedByReason = make(map[string]int)
		for _, row := range rows {
			result.Next = row.Cursor
			switch {
			case row.CreatedAt >= cutoff.Unix():
				result.ProtectedByReason["clock"]++
			case len(row.Reasons) == 0 && !row.HasTags:
				ids = append(ids, row.Cursor.ID)
				continue
			default:
				if row.HasTags {
					result.ProtectedByReason["signed_tags"]++
				}
				for _, reason := range row.Reasons {
					result.ProtectedByReason[reason]++
				}
			}
			result.ProtectedJSONBytes += row.JSONBytes
		}
		if len(ids) == 0 {
			return nil
		}
		// Generation ownership excludes all competing rehearsal writes
		// between the dependency check and the guarded delete.
		deleted, err := tx.Exec(ctx, `
			DELETE FROM events e WHERE e.id=ANY($1) AND e.kind=1
			  AND e.created_at<$2 AND e.first_seen_at<$3
			  AND e.raw_json->'tags'='[]'::jsonb
			  AND NOT EXISTS (SELECT FROM replaceable_state w WHERE w.event_id=e.id)
		`, ids, cutoff.Unix(), cutoff)
		if err != nil {
			return err
		}
		result.Expired = deleted.RowsAffected()
		if result.Expired > 0 && cutoff.Unix() > owner.closedBefore {
			result.ClosedBefore = cutoff.Unix()
			_, err = tx.Exec(ctx, "UPDATE lifecycle_rehearsal_policy SET closed_before=$1 WHERE singleton", result.ClosedBefore)
		}
		return err
	})
	if err != nil {
		return LifecycleExpiryTrial{}, err
	}
	return result, nil
}
