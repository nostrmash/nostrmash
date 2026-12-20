package retention

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

// SupersededCursor follows the existing indexed purge queue order. It does
// not look at the event's first-seen clock when advancing the page.
type SupersededCursor struct {
	CreatedAt int64
	EventID   string
}

type SupersededPreview struct {
	Coverage         string                 `json:"coverage"`
	Generation       uint64                 `json:"generation"`
	Mode             lifecycle.DurationMode `json:"mode"`
	Scanned          int                    `json:"scanned"`
	LocallyClear     int                    `json:"local_marker_free"`
	LocallyClearJSON int64                  `json:"local_marker_free_json_bytes"`
	Protected        map[string]int         `json:"protected_by_reason"`
	Next             SupersededCursor       `json:"-"`
}

// PreviewSupersededLifecycle compares one indexed page of the established
// maintenance queue to the proposed version horizon. It never writes the
// queue or lifts external custody. No marker-free count authorizes deletion.
func (s *Retention) PreviewSupersededLifecycle(ctx context.Context, policy lifecycle.Effective, asOf time.Time, after SupersededCursor, limit int) (SupersededPreview, error) {
	horizon := policy.Retention[lifecycle.Superseded]
	result := SupersededPreview{Coverage: "partial", Generation: policy.Generation, Mode: horizon.Mode, Protected: make(map[string]int)}
	if s == nil || s.pool == nil || policy.Generation == 0 || asOf.IsZero() || asOf.After(time.Now()) ||
		limit < 1 || limit > lifecyclePreviewMaxPage || (after.EventID != "" && !previewEventID(after.EventID)) ||
		(after.EventID == "" && after.CreatedAt != 0) {
		return result, fmt.Errorf("superseded preview requires a policy, observation time and bounded page")
	}
	switch horizon.Mode {
	case lifecycle.Unlimited, lifecycle.Inherited:
		return result, nil
	case lifecycle.Finite:
		if horizon.Days == nil || *horizon.Days < 1 || *horizon.Days > 36525 {
			return result, fmt.Errorf("invalid superseded retention horizon")
		}
	default:
		return result, fmt.Errorf("superseded retention is missing")
	}
	cutoff := asOf.UTC().AddDate(0, 0, -*horizon.Days)
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return result, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := GuardLifecycleTransaction(ctx, tx); err != nil {
		return result, err
	}
	rows, err := tx.Query(ctx, supersededPreviewSQL, after.CreatedAt, after.EventID, limit, cutoff, int32Kinds(supersededReplaceableKinds))
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var cursor SupersededCursor
		var length int64
		var held string
		if err := rows.Scan(&cursor.CreatedAt, &cursor.EventID, &length, &held); err != nil {
			return result, err
		}
		result.Scanned++
		result.Next = cursor
		if held == "" {
			result.LocallyClear++
			result.LocallyClearJSON += length
			continue
		}
		result.Protected[held]++
	}
	if err := rows.Err(); err != nil {
		return result, err
	}
	return result, tx.Commit(ctx)
}

// Bound queue reads before testing clocks or consulting signed proof indexes.
// A queue entry may predate a deletion, interrupted derivation or new winner.
const supersededPreviewSQL = `
WITH queued AS MATERIALIZED (
    SELECT created_at,event_id FROM replaceable_event_purge
    WHERE (created_at,event_id)>($1,$2) ORDER BY created_at,event_id LIMIT $3
), sources AS (
    SELECT q.created_at AS queued_at,q.event_id AS queued_id,e.*,
        CASE WHEN e.kind>=30000 AND e.kind<40000 THEN coalesce((
            SELECT t.value FROM event_tags t WHERE t.event_id=e.id AND t.tag_name='d' AND t.value_index=0
            ORDER BY t.tag_index LIMIT 1), '') ELSE '' END AS coordinate
    FROM queued q LEFT JOIN events e ON e.id=q.event_id
)
SELECT queued_at,queued_id,coalesce(pg_column_size(e.raw_json),0),
    CASE
        WHEN e.id IS NULL THEN 'missing_source'
        WHEN NOT (e.kind=ANY($5)) THEN 'outside_supported_kinds'
        WHEN e.created_at>=extract(epoch FROM $4::timestamptz) OR e.first_seen_at>=$4 THEN 'clock'
        WHEN NOT EXISTS (SELECT FROM replaceable_state w JOIN events head ON head.id=w.event_id
            WHERE (w.pubkey,w.kind,w.d_tag)=(e.pubkey,e.kind,e.coordinate)
                AND (head.pubkey,head.kind,head.created_at)=(w.pubkey,w.kind,w.created_at)
                AND NOT relay_intel_deleted(w.pubkey,w.kind,w.d_tag,w.event_id,w.created_at)
                AND (w.created_at>e.created_at OR (w.created_at=e.created_at AND w.event_id<e.id)))
            THEN 'winner_unproved'
        WHEN e.kind IN (3,10000,10001,10003,30023) THEN 'graph_enforcement_or_product_proof'
        WHEN EXISTS (SELECT FROM jobs j WHERE j.idempotency_key='derive_event_bundle:'||e.id
                      AND j.status IN ('pending','running','dead'))
             OR EXISTS (SELECT FROM relay_intel_repairs r WHERE r.winner_event_id=e.id AND r.status IN ('pending','queued','running'))
             THEN 'pending'
        WHEN EXISTS (SELECT FROM lifecycle_reference_reservations p WHERE p.event_id=e.id)
             OR EXISTS (SELECT FROM lifecycle_evidence_owners o JOIN lifecycle_evidence_pins p ON p.receipt_id=o.current_receipt_id
                        WHERE p.event_key=CASE WHEN e.id~'^[0-9a-f]{64}$' THEN decode(e.id,'hex') END)
             OR EXISTS (SELECT FROM event_references r WHERE r.referenced_event_id=e.id)
             OR EXISTS (SELECT FROM event_tags t WHERE t.tag_name='e' AND t.value=e.id)
             THEN 'referenced'
        ELSE '' END
FROM sources e ORDER BY queued_at,queued_id`
