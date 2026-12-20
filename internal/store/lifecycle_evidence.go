package store

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const lifecyclePinPoolLimit = 120000
const lifecycleReceiptHistory = 16

// LifecycleEvidenceAttestation binds one ordered inventory to the policy,
// owner, cutoff and producer validity window. Sign the JSON returned by
// SigningPayload, which also supplies a distinct signature purpose.
type LifecycleEvidenceAttestation struct {
	Owner        string `json:"owner"`
	Generation   uint64 `json:"generation"`
	PolicyDigest string `json:"policy_digest"`
	Revision     int64  `json:"revision"`
	KeyEpoch     int64  `json:"key_epoch,omitempty"`
	Cutoff       int64  `json:"cutoff"`
	ValidUntil   int64  `json:"valid_until"`
	PinCount     int    `json:"pin_count"`
	PinDigest    string `json:"pin_digest"`
}

func (a LifecycleEvidenceAttestation) SigningPayload() ([]byte, error) {
	return json.Marshal(struct {
		Purpose string `json:"purpose"`
		LifecycleEvidenceAttestation
	}{"nostrmash-lifecycle-custody-v1", a})
}

type LifecycleEvidenceImport struct {
	Attestation LifecycleEvidenceAttestation `json:"attestation"`
	EventIDs    []string                     `json:"event_ids"`
	Signature   []byte                       `json:"signature"`
}

func decodeLifecycleEvidence(input LifecycleEvidenceImport, now time.Time) ([][]byte, []byte, error) {
	a := input.Attestation
	if !slices.Contains([]string{"creator", "enforcement", "financial", "user_references"}, a.Owner) ||
		a.Generation == 0 || a.Revision < 1 || a.KeyEpoch < 0 || a.Cutoff <= 0 || a.Cutoff > now.Unix() ||
		a.ValidUntil <= now.Unix() || a.ValidUntil > now.Add(24*time.Hour).Unix() ||
		input.EventIDs == nil || a.PinCount != len(input.EventIDs) || a.PinCount > lifecyclePinPoolLimit || len(input.Signature) != ed25519.SignatureSize {
		return nil, nil, errors.New("lifecycle evidence has invalid identity, clock or size")
	}
	ids := make([][]byte, 0, len(input.EventIDs))
	digest := sha256.New()
	var previous string
	for _, id := range input.EventIDs {
		key, err := hex.DecodeString(id)
		if err != nil || len(key) != 32 || hex.EncodeToString(key) != id || id <= previous {
			return nil, nil, errors.New("lifecycle evidence IDs must be unique, sorted lowercase hex")
		}
		previous = id
		ids = append(ids, key)
		_, _ = digest.Write(key)
	}
	sum := digest.Sum(nil)
	if hex.EncodeToString(sum) != a.PinDigest {
		return nil, nil, errors.New("lifecycle evidence digest is incomplete or does not match the inventory")
	}
	return ids, sum, nil
}

// ImportLifecycleEvidence replaces the owner's signed inventory for the
// active generation, or the pending proposal while Legacy serves.
func ImportLifecycleEvidence(ctx context.Context, pool *pgxpool.Pool, input LifecycleEvidenceImport) (int64, error) {
	a := input.Attestation
	ids, sum, err := decodeLifecycleEvidence(input, time.Now())
	if err != nil {
		return 0, err
	}
	message, err := a.SigningPayload()
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var receipt int64
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='500ms'; SET LOCAL statement_timeout='2s'"); err != nil {
			return err
		}
		state, err := readLifecycleAuthority(ctx, tx, true)
		if err != nil {
			return err
		}
		expected := LifecycleProposalRef{state.ActiveGeneration, state.ActiveDigest}
		if state.ActiveGeneration == 0 && state.Proposed != nil {
			expected = state.Proposed.LifecycleProposalRef
		}
		if expected != (LifecycleProposalRef{a.Generation, a.PolicyDigest}) {
			return ErrLifecycleProposalChanged
		}
		var publicKey []byte
		var limit, ownerReferences int
		var revisionFloor, keyEpoch int64
		var currentReceipt *int64
		if err := tx.QueryRow(ctx, `SELECT public_key, pin_limit, revision_floor, current_receipt_id, key_epoch, reference_count
			FROM lifecycle_evidence_owners WHERE owner=$1 FOR UPDATE`, a.Owner).
			Scan(&publicKey, &limit, &revisionFloor, &currentReceipt, &keyEpoch, &ownerReferences); err != nil {
			return err
		}
		signedEpoch := a.KeyEpoch
		if signedEpoch == 0 {
			// The staged v1 format predates rotation. Its signature is
			// valid only for the initial producer key epoch.
			signedEpoch = 1
		}
		if signedEpoch != keyEpoch || !ed25519.Verify(publicKey, message, input.Signature) ||
			a.PinCount+ownerReferences > limit || time.Now().Unix() >= a.ValidUntil {
			return errors.New("lifecycle evidence fails producer verification, quota or freshness")
		}
		if currentReceipt != nil && a.Revision == revisionFloor {
			var signature []byte
			if err := tx.QueryRow(ctx, `SELECT signature FROM lifecycle_evidence_receipts WHERE id=$1`, *currentReceipt).
				Scan(&signature); err != nil {
				return err
			}
			if bytes.Equal(signature, input.Signature) {
				receipt = *currentReceipt
				return nil
			}
		}
		if a.Revision <= revisionFloor {
			return errors.New("lifecycle evidence revision is stale or already occupied")
		}
		var otherPins int64
		if err := tx.QueryRow(ctx, `SELECT s.reference_count + coalesce((SELECT sum(r.pin_count)
			FROM lifecycle_evidence_owners o JOIN lifecycle_evidence_receipts r ON r.id=o.current_receipt_id
			WHERE o.owner<>$1),0) FROM lifecycle_policy_state s WHERE s.singleton`, a.Owner).Scan(&otherPins); err != nil {
			return err
		}
		if otherPins+int64(a.PinCount) > lifecyclePinPoolLimit {
			return errors.New("lifecycle evidence pool requires reconciliation")
		}
		if err := tx.QueryRow(ctx, `INSERT INTO lifecycle_evidence_receipts
		        (owner,generation,policy_digest,revision,cutoff,valid_until,pin_count,pin_digest,public_key,signature,key_epoch)
		        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING id`,
			a.Owner, a.Generation, a.PolicyDigest, a.Revision, time.Unix(a.Cutoff, 0), time.Unix(a.ValidUntil, 0),
			a.PinCount, sum, publicKey, input.Signature, keyEpoch).Scan(&receipt); err != nil {
			return err
		}
		if err := replaceLifecycleEvidencePins(ctx, tx, a.Owner, ids); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE lifecycle_evidence_owners SET current_receipt_id=$2,revision_floor=$3
			WHERE owner=$1`, a.Owner, receipt, a.Revision); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM lifecycle_evidence_receipts r USING (
			SELECT id FROM lifecycle_evidence_receipts WHERE owner=$1 ORDER BY id DESC OFFSET $2
		) old WHERE r.id=old.id`, a.Owner, lifecycleReceiptHistory)
		return err
	})
	if err != nil {
		return 0, err
	}
	return receipt, nil
}

// Stage one bounded key set before taking the difference. Renewing identical
// evidence then advances metadata without rewriting permanent pin rows.
func replaceLifecycleEvidencePins(ctx context.Context, tx pgx.Tx, owner string, ids [][]byte) error {
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE lifecycle_evidence_next (event_key bytea PRIMARY KEY) ON COMMIT DROP`); err != nil {
		return err
	}
	if len(ids) != 0 {
		count, err := tx.CopyFrom(ctx, pgx.Identifier{"pg_temp", "lifecycle_evidence_next"}, []string{"event_key"},
			pgx.CopyFromSlice(len(ids), func(i int) ([]any, error) { return []any{ids[i]}, nil }))
		if err != nil {
			return err
		}
		if count != int64(len(ids)) {
			return errors.New("lifecycle evidence inventory did not stage in full")
		}
	}
	if _, err := tx.Exec(ctx, `DELETE FROM lifecycle_evidence_current_pins p WHERE p.owner=$1
		AND NOT EXISTS (SELECT FROM pg_temp.lifecycle_evidence_next n WHERE n.event_key=p.event_key)`, owner); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `INSERT INTO lifecycle_evidence_current_pins(owner,event_key)
		SELECT $1,event_key FROM pg_temp.lifecycle_evidence_next ON CONFLICT DO NOTHING`, owner)
	return err
}

// RotateLifecycleEvidenceKey changes the registered producer key after the
// operator verifies its ownership. The revision floor survives the change,
// and older inventory remains held until the new producer supplies a receipt.
func RotateLifecycleEvidenceKey(ctx context.Context, pool *pgxpool.Pool, owner string, previous, next ed25519.PublicKey) error {
	if len(previous) != ed25519.PublicKeySize || len(next) != ed25519.PublicKeySize || bytes.Equal(previous, next) {
		return errors.New("lifecycle evidence rotation requires two distinct producer keys")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='500ms'; SET LOCAL statement_timeout='2s'`); err != nil {
			return err
		}
		if _, err := readLifecycleAuthority(ctx, tx, true); err != nil {
			return err
		}
		result, err := tx.Exec(ctx, `UPDATE lifecycle_evidence_owners
			SET previous_public_key=public_key, public_key=$3,key_epoch=key_epoch+1,key_rotated_at=clock_timestamp()
			WHERE owner=$1 AND public_key=$2`, owner, []byte(previous), []byte(next))
		if err != nil {
			return err
		}
		if result.RowsAffected() != 1 {
			return errors.New("lifecycle evidence producer key changed since review")
		}
		return nil
	})
}
