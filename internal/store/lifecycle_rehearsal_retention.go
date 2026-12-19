package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store/retention"
	"github.com/nostrmash/nostrmash/internal/store/retention/retentiondb"
)

type LifecycleExpiryTrial struct {
	Examined           int
	Expired            int64
	ExaminedTotal      int64
	ExpiredTotal       int64
	Complete           bool
	ClosedBefore       int64
	ProtectedByReason  map[string]int
	ProtectedJSONBytes int64
}

// ExpireKind1 exercises bounded deletion and replay fencing on a disposable
// generation. Cursor and totals advance in the same commit as the deletion.
func (r *LifecycleRehearsal) ExpireKind1(ctx context.Context, asOf time.Time, limit int) (LifecycleExpiryTrial, error) {
	return r.expireKind1(ctx, asOf, limit, false)
}

// ExpireActiveKind1Trial exercises the serving frontier and writer barrier
// with the same bounded selector and exact signed custody. It requires the
// installed disposable rehearsal; serving roles cannot construct this path.
func (r *LifecycleRehearsal) ExpireActiveKind1Trial(ctx context.Context, asOf time.Time, limit int) (LifecycleExpiryTrial, error) {
	if r == nil || !r.proposalBound || r.schema == "" {
		return LifecycleExpiryTrial{}, errors.New("active expiry trial requires a disposable signed custody rehearsal")
	}
	return r.expireKind1(ctx, asOf, limit, true)
}

func (r *LifecycleRehearsal) expireKind1(ctx context.Context, asOf time.Time, limit int, active bool) (LifecycleExpiryTrial, error) {
	var result LifecycleExpiryTrial
	asOf = asOf.UTC().Truncate(time.Second)
	if !asOf.After(time.Unix(0, 0)) || asOf.After(time.Now()) || limit < 1 || limit > 32 {
		return result, errors.New("lifecycle expiry requires a past observation and a page of at most 32 rows")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err := pgx.BeginTxFunc(ctx, r.store.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if err := retention.GuardLifecycleTransaction(ctx, tx); err != nil {
			return err
		}
		closedBefore, err := r.lockExpiryGeneration(ctx, tx, active)
		if err != nil {
			return err
		}
		result.ClosedBefore = closedBefore
		horizon := r.policy.Retention[lifecycle.Canonical]
		if horizon.Mode != lifecycle.Finite {
			result.Complete = true
			return nil
		}

		var scanAt time.Time
		var cursor retention.LifecycleCursor
		var custody []byte
		if err := tx.QueryRow(ctx, `SELECT custody, scan_at, scan_seen_at, scan_id,
			    scan_complete, scan_examined, scan_expired FROM lifecycle_rehearsal_policy WHERE singleton`).
			Scan(&custody, &scanAt, &cursor.FirstSeenAt, &cursor.ID, &result.Complete, &result.ExaminedTotal, &result.ExpiredTotal); err != nil {
			return err
		}
		if !scanAt.After(time.Unix(0, 0)) || result.Complete && asOf.After(scanAt) {
			cursor = retention.LifecycleCursor{}
			result.Complete, result.ExaminedTotal, result.ExpiredTotal = false, 0, 0
		} else if !asOf.Equal(scanAt) {
			return errors.New("lifecycle expiry requires the current scan boundary")
		} else if result.Complete {
			return nil
		}
		req := retention.LifecyclePreviewRequest{Generation: r.policy.Generation,
			AsOf: asOf, Days: *horizon.Days, Limit: limit}
		if r.proposalBound {
			// The shared authority lock held by readGeneration also fences
			// inventory replacement, key rotation and new reference reservations.
			req.EvidenceDigest = r.policy.Digest
			req.ActiveEvidence = active
		} else {
			var evidence []LifecycleCustodyEvidence
			if err := json.Unmarshal(custody, &evidence); err != nil {
				return err
			}
			pins, err := lifecycleCustodyPins(evidence, time.Now(), asOf.AddDate(0, 0, -*horizon.Days))
			if err != nil {
				return err
			}
			req.ProtectedIDs = pins
		}
		if cursor.ID != "" {
			req.After = cursor
		}
		rows, cutoff, err := retention.ScanLifecycleCandidates(ctx, tx, req)
		if err != nil {
			return err
		}
		ids := make([]string, 0, len(rows))
		result.Examined = len(rows)
		result.Complete = len(rows) < limit
		result.ProtectedByReason = make(map[string]int)
		for _, row := range rows {
			cursor = row.Cursor
			switch {
			case !time.Unix(row.CreatedAt, 0).Before(cutoff):
				result.ProtectedByReason["clock"]++
			case len(row.Reasons) == 0:
				ids = append(ids, row.Cursor.ID)
				continue
			default:
				for _, reason := range row.Reasons {
					result.ProtectedByReason[reason]++
				}
			}
			result.ProtectedJSONBytes += row.JSONBytes
		}
		if len(ids) != 0 {
			// The generation lock excludes other rehearsal writers between
			// the dependency scan and the guarded delete.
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
			if result.Expired != int64(len(ids)) {
				return errors.New("lifecycle expiry candidates changed inside the guarded page")
			}
			result.ClosedBefore = max(cutoff.Unix(), closedBefore)
			if active {
				if _, err := tx.Exec(ctx, `UPDATE lifecycle_policy_state SET canonical_closed_before=$1 WHERE singleton`, result.ClosedBefore); err != nil {
					return err
				}
			}
		}
		if cursor.FirstSeenAt.IsZero() {
			cursor.FirstSeenAt = time.Unix(0, 0)
		}
		result.ExaminedTotal += int64(result.Examined)
		result.ExpiredTotal += result.Expired
		_, err = tx.Exec(ctx, `UPDATE lifecycle_rehearsal_policy SET closed_before=$1, scan_at=$2,
			scan_seen_at=$3, scan_id=$4, scan_complete=$5, scan_examined=$6, scan_expired=$7 WHERE singleton`,
			result.ClosedBefore, asOf, cursor.FirstSeenAt, cursor.ID, result.Complete, result.ExaminedTotal, result.ExpiredTotal)
		return err
	})
	if err != nil {
		return LifecycleExpiryTrial{}, err
	}
	return result, nil
}

func (r *LifecycleRehearsal) lockExpiryGeneration(ctx context.Context, tx pgx.Tx, active bool) (int64, error) {
	if !active {
		return r.readGeneration(ctx, tx, true)
	}
	// Lock active authority before taking the rehearsal cursor lock. The
	// exclusive lock serializes both custody updates and serving writers.
	var closedBefore int64
	if err := tx.QueryRow(ctx, `SELECT canonical_closed_before FROM lifecycle_policy_state
		WHERE singleton AND current_schema()=$1 AND active_generation=$2 AND active_digest=$3 FOR UPDATE`,
		r.schema, r.policy.Generation, r.policy.Digest).Scan(&closedBefore); err != nil {
		return 0, err
	}
	if _, _, err := claimExpectedLifecycle(ctx, tx, LifecycleProposalRef{r.policy.Generation, r.policy.Digest}); err != nil {
		return 0, err
	}
	if _, err := r.readInstalledGeneration(ctx, tx, true); err != nil {
		return 0, err
	}
	return closedBefore, nil
}

// ExpireSecondaryProvenance uses the existing first-sighting ownership and
// indexed secondary purge under the same disposable policy fence. A shorter
// existing maintenance clock takes precedence over the profile recommendation.
// A fixed asOf lets the caller retry batches against the same cutoff.
func (r *LifecycleRehearsal) ExpireSecondaryProvenance(ctx context.Context, asOf time.Time, existingWindow time.Duration, limit int) (int64, error) {
	asOf = asOf.UTC()
	if !asOf.After(time.Unix(0, 0)) || asOf.After(time.Now()) || existingWindow <= 0 || limit < 1 || limit > 32 {
		return 0, errors.New("secondary provenance expiry requires an existing clock, a past observation and a page of at most 32 rows")
	}
	cutoff := asOf.Add(-existingWindow)
	if horizon := r.policy.Retention[lifecycle.Provenance]; horizon.Mode == lifecycle.Finite {
		if profileCutoff := asOf.AddDate(0, 0, -*horizon.Days); profileCutoff.After(cutoff) {
			cutoff = profileCutoff
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var removed int64
	err := pgx.BeginFunc(ctx, r.store.pool, func(tx pgx.Tx) error {
		if err := retention.GuardLifecycleTransaction(ctx, tx); err != nil {
			return err
		}
		if _, err := r.readGeneration(ctx, tx, false); err != nil {
			return err
		}
		var err error
		removed, err = retentiondb.New(tx).PurgeStaleEventRelays(ctx, retentiondb.PurgeStaleEventRelaysParams{
			SeenBefore: pgtype.Timestamptz{Time: cutoff, Valid: true}, RowLimit: int32(limit),
		})
		return err
	})
	if err != nil {
		return 0, err
	}
	return removed, nil
}

// TrimAgedSearchNoteBodies qualifies the independent search family's old-body
// grooming. This only changes the SQL note-text projection. Search documents,
// the external index and the signed canonical source remain separately owned.
func (r *LifecycleRehearsal) TrimAgedSearchNoteBodies(ctx context.Context, asOf time.Time, existingWindow time.Duration, limit int) (int64, bool, error) {
	asOf = asOf.UTC().Truncate(time.Second)
	if !asOf.After(time.Unix(0, 0)) || asOf.After(time.Now()) || existingWindow <= 0 || limit < 1 || limit > 32 {
		return 0, false, errors.New("search body trim requires an existing clock, a past observation and a page of at most 32 rows")
	}
	cutoff := asOf.Add(-existingWindow)
	if horizon := r.policy.Retention[lifecycle.Search]; horizon.Mode == lifecycle.Finite {
		if profileCutoff := asOf.AddDate(0, 0, -*horizon.Days); profileCutoff.After(cutoff) {
			cutoff = profileCutoff
		}
	}
	cutoff = cutoff.Truncate(time.Microsecond)
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var trimmed int64
	var more bool
	err := pgx.BeginFunc(ctx, r.store.pool, func(tx pgx.Tx) error {
		if err := retention.GuardLifecycleTransaction(ctx, tx); err != nil {
			return err
		}
		if _, err := r.readGeneration(ctx, tx, true); err != nil {
			return err
		}
		var pending pgtype.Timestamptz
		if err := tx.QueryRow(ctx, `SELECT search_trim_before FROM lifecycle_rehearsal_policy WHERE singleton`).Scan(&pending); err != nil {
			return err
		}
		if pending.Valid && !cutoff.Equal(pending.Time) {
			return errors.New("search body trim requires the current scan boundary")
		}
		var err error
		trimmed, more, err = retention.RehearseSearchDocumentBodyTrim(ctx, tx, cutoff, limit)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE lifecycle_rehearsal_policy SET search_trim_before=$1 WHERE singleton`,
			pgtype.Timestamptz{Time: cutoff, Valid: more})
		return err
	})
	if err != nil {
		return 0, false, err
	}
	return trimmed, more, nil
}
