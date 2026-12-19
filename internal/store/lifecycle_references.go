package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ReserveLifecycleReference protects a local proof before a producer commits
// a reference to it. The producer uses an opaque, producer-scoped key and
// keeps the receipt until its separate reference can safely be released.
func ReserveLifecycleReference(ctx context.Context, pool *pgxpool.Pool, owner, referenceKey, eventID string) (int64, error) {
	key, err := hex.DecodeString(referenceKey)
	if err != nil || len(key) != 32 || hex.EncodeToString(key) != referenceKey {
		return 0, errors.New("lifecycle reference requires a lowercase 32-byte producer key")
	}
	eventKey, err := hex.DecodeString(eventID)
	if err != nil || len(eventKey) != 32 || hex.EncodeToString(eventKey) != eventID {
		return 0, errors.New("lifecycle reference requires an exact signed event ID")
	}
	var id int64
	err = withLifecycleReferenceAuthority(ctx, pool, func(ctx context.Context, tx pgx.Tx, total int) error {
		var err error
		id, err = reserveLifecycleReferenceTx(ctx, tx, owner, key, eventID, total)
		return err
	})
	if err != nil {
		return 0, err
	}
	return id, nil
}

func reserveLifecycleReferenceTx(ctx context.Context, tx pgx.Tx, owner string, key []byte, eventID string, total int) (int64, error) {
	var limit, count, pins int
	if err := tx.QueryRow(ctx, `SELECT o.pin_limit,o.reference_count,coalesce(r.pin_count,0)
			FROM lifecycle_evidence_owners o LEFT JOIN lifecycle_evidence_receipts r ON r.id=o.current_receipt_id
			WHERE o.owner=$1 FOR UPDATE OF o`, owner).Scan(&limit, &count, &pins); err != nil {
		return 0, err
	}
	var id int64
	var existingEvent string
	err := tx.QueryRow(ctx, `SELECT id,event_id FROM lifecycle_reference_reservations WHERE owner=$1 AND reference_key=$2`, owner, key).
		Scan(&id, &existingEvent)
	if err == nil {
		if existingEvent != eventID {
			return 0, errors.New("lifecycle reference key already identifies another event")
		}
		return id, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, err
	}
	var allPins int
	if err := tx.QueryRow(ctx, `SELECT coalesce(sum(r.pin_count),0)
			FROM lifecycle_evidence_owners o JOIN lifecycle_evidence_receipts r ON r.id=o.current_receipt_id`).Scan(&allPins); err != nil {
		return 0, err
	}
	if count+pins >= limit || total+allPins >= lifecyclePinPoolLimit {
		return 0, errors.New("lifecycle reference quota exhausted")
	}
	if err := tx.QueryRow(ctx, `INSERT INTO lifecycle_reference_reservations(owner,reference_key,event_id)
			VALUES ($1,$2,$3) RETURNING id`, owner, key, eventID).Scan(&id); err != nil {
		return 0, err
	}
	return id, adjustLifecycleReferences(ctx, tx, owner, 1)
}

// ProtectReportSource reserves one exact local proof per projected report in
// the same transaction. The target of a report cannot request a reservation.
func (r *LifecycleRehearsal) ProtectReportSource(ctx context.Context, tx pgx.Tx, eventID string) error {
	if !r.proposalBound {
		return errors.New("report evidence requires a durable lifecycle proposal")
	}
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='500ms'; SET LOCAL statement_timeout='2s'"); err != nil {
		return err
	}
	// Obtain exclusive authority before reading the proposal. Upgrading a
	// shared lock after another producer arrived could deadlock both writers.
	total, err := lockLifecycleReferenceAuthority(ctx, tx)
	if err != nil {
		return err
	}
	if _, err := r.readGeneration(ctx, tx, false); err != nil {
		return err
	}
	var kind int
	if err := tx.QueryRow(ctx, "SELECT kind FROM events WHERE id=$1", eventID).Scan(&kind); err != nil {
		return err
	}
	if kind != 1984 {
		return errors.New("report evidence requires a canonical kind-1984 source")
	}
	key := sha256.Sum256([]byte("nostrmash/report-proof/v1/" + eventID))
	_, err = reserveLifecycleReferenceTx(ctx, tx, "enforcement", key[:], eventID, total)
	return err
}

// FenceCreatorEvidence keeps the generation stable across selection and
// enrollment. Expiry takes the conflicting lock before its dependency scan.
// The existing replay-target row owns the event through its correction clock.
func (r *LifecycleRehearsal) FenceCreatorEvidence(ctx context.Context, tx pgx.Tx) error {
	if !r.proposalBound {
		return errors.New("creator evidence requires a durable lifecycle proposal")
	}
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='500ms'; SET LOCAL statement_timeout='2s'"); err != nil {
		return err
	}
	_, err := r.readGeneration(ctx, tx, false)
	return err
}

// ReleaseLifecycleReference releases the exact previous receipt after its
// owner establishes that the downstream reference has been removed. Repeated
// releases of an absent receipt cannot remove a newer reservation.
func ReleaseLifecycleReference(ctx context.Context, pool *pgxpool.Pool, owner string, id int64) error {
	if owner == "" || id <= 0 {
		return errors.New("lifecycle reference release requires an exact owner and receipt")
	}
	return withLifecycleReferenceAuthority(ctx, pool, func(ctx context.Context, tx pgx.Tx, _ int) error {
		result, err := tx.Exec(ctx, `DELETE FROM lifecycle_reference_reservations WHERE owner=$1 AND id=$2`, owner, id)
		if err != nil || result.RowsAffected() == 0 {
			return err
		}
		return adjustLifecycleReferences(ctx, tx, owner, -1)
	})
}

func withLifecycleReferenceAuthority(ctx context.Context, pool *pgxpool.Pool, run func(context.Context, pgx.Tx, int) error) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='500ms'; SET LOCAL statement_timeout='2s'`); err != nil {
			return err
		}
		// Use the proposal/renewal lock. A renewal and a reservation cannot
		// each spend the same headroom or invalidate a reader's inventory.
		count, err := lockLifecycleReferenceAuthority(ctx, tx)
		if err != nil {
			return err
		}
		return run(ctx, tx, count)
	})
}

func lockLifecycleReferenceAuthority(ctx context.Context, tx pgx.Tx) (int, error) {
	var count int
	err := tx.QueryRow(ctx, `SELECT reference_count FROM lifecycle_policy_state WHERE singleton FOR UPDATE`).Scan(&count)
	return count, err
}

func adjustLifecycleReferences(ctx context.Context, tx pgx.Tx, owner string, change int) error {
	if _, err := tx.Exec(ctx, `UPDATE lifecycle_evidence_owners SET reference_count=reference_count+$2 WHERE owner=$1`, owner, change); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE lifecycle_policy_state SET reference_count=reference_count+$1 WHERE singleton`, change)
	return err
}
