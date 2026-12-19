package retention

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const lifecyclePreviewMaxPage = 128
const lifecyclePreviewMaxPins = 256

type LifecycleCursor struct {
	FirstSeenAt time.Time
	ID          string
}

type LifecyclePreviewRequest struct {
	Generation uint64
	AsOf       time.Time
	Days       int
	Limit      int
	After      LifecycleCursor

	// Supplied protected source IDs are additive to independently recorded
	// local custody. External custody is partial until its producer attests
	// a complete generation. Absence of a pin is never permission to expire.
	ProtectedIDs []string
	// EvidenceDigest requires all four current, signed inventories for this
	// exact proposal. It is an audit input, never a permission to expire.
	EvidenceDigest string
	// ActiveEvidence selects the elected generation instead of the pending
	// proposal. It still requires the complete signed inventories.
	ActiveEvidence bool
}

type LifecyclePreviewReport struct {
	Generation       uint64           `json:"generation"`
	Cutoff           time.Time        `json:"cutoff"`
	Scanned          int              `json:"scanned"`
	ScannedJSONBytes int64            `json:"scanned_json_bytes"`
	OldBothClocks    int              `json:"old_both_clocks"`
	LocalMarkerFree  int              `json:"local_marker_free"`
	LocalFreeBytes   int64            `json:"local_marker_free_json_bytes"`
	Protected        map[string]int   `json:"protected_by_reason"`
	ProtectedBytes   map[string]int64 `json:"protected_json_bytes_by_reason"`
	Coverage         string           `json:"coverage"`
	Custody          string           `json:"custody,omitempty"`
	PageFull         bool             `json:"page_full"`
	Next             LifecycleCursor  `json:"-"`
}

// LifecycleCandidate contains the bounded local checks for one observed row.
// Each reason represents overlapping ownership. Completeness is supplied
// separately by the owner of the enclosing lifecycle generation.
type LifecycleCandidate struct {
	Cursor    LifecycleCursor
	CreatedAt int64
	JSONBytes int64
	Reasons   []string
}

const lifecyclePreviewSQL = `
WITH cohort AS MATERIALIZED (
 SELECT id, pubkey, created_at, first_seen_at, compact_reply, pg_column_size(raw_json) AS bytes,
        (raw_json->'tags') IS DISTINCT FROM '[]'::jsonb AS has_tags,
        coalesce((raw_json->'tags') @> '[["-"]]'::jsonb,false) AS protected_event
 FROM events
 WHERE kind=1 AND first_seen_at<$1 AND (first_seen_at,id)>($2,$3)
 ORDER BY first_seen_at,id
 LIMIT $4
)
SELECT s.id,s.first_seen_at,s.created_at,s.bytes,s.has_tags, `

const lifecyclePreviewChecksSQL = ` AS pinned,
       EXISTS(SELECT FROM replaceable_state w WHERE w.event_id=s.id OFFSET 0) AS current_winner,
       -- Every visible edge protects its direct ancestor. Applying this
       -- rule to each row also protects indirect ancestors without walking
       -- the whole graph. Leave unresolved or partially indexed roots held.
       EXISTS(SELECT FROM thread_edges t WHERE t.child_event_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM thread_edges t WHERE t.parent_event_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM thread_edges t WHERE t.root_event_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM unresolved_thread_references x WHERE x.missing_event_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM event_references r WHERE r.referenced_event_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM comment_edges c WHERE c.parent_event_id=s.id AND c.parent_event_id<>'' OFFSET 0)
        OR EXISTS(SELECT FROM comment_edges c WHERE c.root_event_id=s.id AND c.root_event_id<>'' OFFSET 0)
        OR EXISTS(SELECT FROM event_tags t WHERE t.tag_name='e' AND t.value=s.id OFFSET 0)
        AS conversation,
       EXISTS(SELECT FROM creator_age_replay_targets c WHERE c.event_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM creator_age_archived_contributions c WHERE c.source_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM creator_event_milestones c WHERE c.event_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM creator_post_age_series c WHERE c.event_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM reply_count_contributions c WHERE c.source_event_id=s.id OFFSET 0)
        AS creator,
       s.compact_reply OR s.protected_event
        OR EXISTS(SELECT FROM report_targets r WHERE r.tag_name='e' AND r.target_value=s.id OFFSET 0)
        OR EXISTS(SELECT FROM deletion_events d WHERE d.target_event_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM event_labels l WHERE l.target_type='e' AND l.target_value=s.id OFFSET 0)
        AS enforcement,
       EXISTS(SELECT FROM zap_receipts z WHERE z.event_id=s.id OFFSET 0) AS financial,
       EXISTS(SELECT FROM jobs j WHERE j.idempotency_key='derive_event_bundle:' || s.id
                    AND j.status IN ('pending','running','dead') OFFSET 0)
        OR EXISTS(SELECT FROM pending_meilisearch_syncs m WHERE m.event_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM profile_public_stats p WHERE p.pubkey=s.pubkey AND p.time_joined=s.created_at OFFSET 0)
        AS pending,
       EXISTS(SELECT FROM applied_stat_deltas h WHERE h.event_id=s.id OFFSET 0)
        OR EXISTS(SELECT FROM historical_effects h WHERE h.event_key=historical_exact_key(s.id)
                    AND h.stored_at IS NOT NULL OFFSET 0) AS historical
FROM cohort s ORDER BY s.first_seen_at,s.id`

// PreviewLifecycle scans one bounded kind-1 page in a read-only transaction.
// The report describes evidence currently visible to this database. Legacy
// roles, other applications and delayed derivation can hold additional proof.
func (s *Retention) PreviewLifecycle(ctx context.Context, req LifecyclePreviewRequest) (LifecyclePreviewReport, error) {
	if s == nil || s.pool == nil {
		return LifecyclePreviewReport{}, fmt.Errorf("retention store is not initialized")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return LifecyclePreviewReport{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := GuardLifecycleTransaction(ctx, tx); err != nil {
		return LifecyclePreviewReport{}, err
	}
	candidates, cutoff, err := ScanLifecycleCandidates(ctx, tx, req)
	if err != nil {
		return LifecyclePreviewReport{}, err
	}
	result := LifecyclePreviewReport{Generation: req.Generation, Cutoff: cutoff, Scanned: len(candidates),
		Coverage: "partial", Protected: make(map[string]int), ProtectedBytes: make(map[string]int64),
		PageFull: len(candidates) == req.Limit}
	if req.EvidenceDigest != "" {
		result.Custody = "signed_inventories_checked"
	}
	for _, row := range candidates {
		result.Next = row.Cursor
		result.ScannedJSONBytes += row.JSONBytes
		if !time.Unix(row.CreatedAt, 0).Before(cutoff) || !row.Cursor.FirstSeenAt.Before(cutoff) {
			result.Protected["clock"]++
			result.ProtectedBytes["clock"] += row.JSONBytes
			continue
		}
		result.OldBothClocks++
		for _, reason := range row.Reasons {
			result.Protected[reason]++
			result.ProtectedBytes[reason] += row.JSONBytes
		}
		if len(row.Reasons) == 0 {
			result.LocalMarkerFree++
			result.LocalFreeBytes += row.JSONBytes
		}
	}
	return result, tx.Commit(ctx)
}

// GuardLifecycleTransaction accepts a DBA-enforced role default of zero
// temporary bytes without giving that role permission to raise the limit.
// Existing operator connections can still set the same restriction locally.
func GuardLifecycleTransaction(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `SET LOCAL statement_timeout='1500ms';
	                     SET LOCAL lock_timeout='150ms';
	                     SET LOCAL max_parallel_workers_per_gather=0;
	                     SELECT CASE WHEN current_setting('temp_file_limit') = '0' THEN '0'
	                                 ELSE set_config('temp_file_limit','0',true) END`)
	return err
}

// ScanLifecycleCandidates reuses the same indexed checks under a caller's
// bounded transaction. It neither locks writers out nor authorizes expiry.
func ScanLifecycleCandidates(ctx context.Context, tx pgx.Tx, req LifecyclePreviewRequest) ([]LifecycleCandidate, time.Time, error) {
	if req.Generation == 0 || req.AsOf.IsZero() || req.Days < 1 || req.Days > 36525 ||
		req.Limit < 1 || req.Limit > lifecyclePreviewMaxPage || len(req.ProtectedIDs) > lifecyclePreviewMaxPins ||
		req.ActiveEvidence && req.EvidenceDigest == "" {
		return nil, time.Time{}, fmt.Errorf("lifecycle preview requires generation, cutoff, finite horizon and bounded inputs")
	}
	if req.After.FirstSeenAt.IsZero() {
		if req.After.ID != "" {
			return nil, time.Time{}, fmt.Errorf("lifecycle cursor requires both first-seen time and ID")
		}
		req.After.FirstSeenAt = time.Unix(0, 0).UTC()
	} else if !previewEventID(req.After.ID) {
		return nil, time.Time{}, fmt.Errorf("lifecycle cursor is not an event ID")
	}
	for _, id := range req.ProtectedIDs {
		if !previewEventID(id) {
			return nil, time.Time{}, fmt.Errorf("protected event IDs must be lowercase hex")
		}
	}
	cutoff := req.AsOf.UTC().AddDate(0, 0, -req.Days)
	args := []any{cutoff, req.After.FirstSeenAt, req.After.ID, req.Limit, append([]string{}, req.ProtectedIDs...)}
	pinned := `s.id=ANY($5) OR EXISTS (SELECT FROM lifecycle_reference_reservations p WHERE p.event_id=s.id OFFSET 0)`
	if req.EvidenceDigest != "" {
		receipts, err := readCustodyReceipts(ctx, tx, req.Generation, req.EvidenceDigest, cutoff, req.ActiveEvidence)
		if err != nil {
			return nil, time.Time{}, err
		}
		args = append(args, receipts)
		if req.ActiveEvidence {
			var producerCustodyInstalled bool
			if err := tx.QueryRow(ctx, `SELECT to_regclass('lifecycle_expiry.unobserved_references') IS NOT NULL`).Scan(&producerCustodyInstalled); err != nil {
				return nil, time.Time{}, err
			}
			if producerCustodyInstalled {
				pinned += ` OR EXISTS (SELECT FROM lifecycle_expiry.unobserved_references p WHERE p.event_id=s.id OFFSET 0)`
			}
		}
		pinned += ` OR CASE WHEN s.id ~ '^[0-9a-f]{64}$' THEN EXISTS (
			SELECT FROM lifecycle_evidence_pins p WHERE p.receipt_id=ANY($6) AND p.event_key=decode(s.id,'hex')
		) ELSE true END`
	}
	rows, err := tx.Query(ctx, lifecyclePreviewSQL+pinned+lifecyclePreviewChecksSQL, args...)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer rows.Close()
	candidates := make([]LifecycleCandidate, 0, req.Limit)
	for rows.Next() {
		var row LifecycleCandidate
		var signedTags, explicit, winner, conversation, creator, enforcement, financial, pending, historical bool
		if err := rows.Scan(&row.Cursor.ID, &row.Cursor.FirstSeenAt, &row.CreatedAt, &row.JSONBytes, &signedTags,
			&explicit, &winner, &conversation, &creator, &enforcement, &financial, &pending, &historical); err != nil {
			return nil, time.Time{}, err
		}
		reasons := []struct {
			name  string
			found bool
		}{
			{"signed_tags", signedTags}, {"explicit", explicit}, {"current_winner", winner},
			{"conversation", conversation}, {"creator", creator}, {"enforcement", enforcement},
			{"finance", financial}, {"pending", pending}, {"historical", historical},
		}
		for _, reason := range reasons {
			if reason.found {
				row.Reasons = append(row.Reasons, reason.name)
			}
		}
		candidates = append(candidates, row)
	}
	return candidates, cutoff, rows.Err()
}

func previewEventID(id string) bool {
	return len(id) == 64 && strings.IndexFunc(id, func(r rune) bool {
		return (r < '0' || r > '9') && (r < 'a' || r > 'f')
	}) < 0
}

// Read the newest receipt for each registered owner. A later receipt with
// insufficient scope or a superseded key blocks the cut instead of falling
// back to an older attestation. Indexed point reads then test each candidate.
func readCustodyReceipts(ctx context.Context, tx pgx.Tx, generation uint64, digest string, cutoff time.Time, active bool) ([]int64, error) {
	rows, err := tx.Query(ctx, `SELECT r.id
		FROM lifecycle_policy_state s
		JOIN lifecycle_policy_generations g ON g.generation=CASE WHEN $4 THEN s.active_generation ELSE s.proposed_generation END
		CROSS JOIN lifecycle_evidence_owners o
		JOIN lifecycle_evidence_receipts r ON r.owner=o.owner AND r.id=o.current_receipt_id
		WHERE s.singleton AND g.generation=$1 AND g.digest=$2
		  AND (NOT $4 AND s.active_generation=0 OR $4 AND s.active_digest=g.digest)
		  AND r.generation=g.generation AND r.policy_digest=g.digest AND r.revision=o.revision_floor AND r.key_epoch=o.key_epoch
		  AND r.cutoff >= $3 AND r.valid_until > statement_timestamp()+interval '2 seconds'
		  AND r.public_key=o.public_key`, generation, digest, cutoff, active)
	if err != nil {
		return nil, err
	}
	receipts, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, err
	}
	if len(receipts) != 4 {
		return nil, fmt.Errorf("lifecycle audit requires four current signed custody inventories for the exact policy")
	}
	return receipts, nil
}
