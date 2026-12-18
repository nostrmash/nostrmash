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
const lifecycleReceiptPoolLimit = 512

// LifecycleEvidenceAttestation binds one ordered inventory to the policy,
// owner, cutoff and producer validity window. Sign the JSON returned by
// SigningPayload, which also supplies a distinct signature purpose.
type LifecycleEvidenceAttestation struct {
	Owner        string `json:"owner"`
	Generation   uint64 `json:"generation"`
	PolicyDigest string `json:"policy_digest"`
	Revision     int64  `json:"revision"`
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
		a.Generation == 0 || a.Revision < 1 || a.Cutoff <= 0 || a.Cutoff > now.Unix() ||
		a.ValidUntil <= now.Unix() || a.ValidUntil > now.Add(24*time.Hour).Unix() ||
		a.PinCount != len(input.EventIDs) || a.PinCount > lifecyclePinPoolLimit || len(input.Signature) != ed25519.SignatureSize {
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

// ImportLifecycleEvidence accepts a signed inventory for the current proposed
// generation. It can only add read-only proof. It never advances retention.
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
		if state.Proposed == nil || state.Proposed.LifecycleProposalRef != (LifecycleProposalRef{a.Generation, a.PolicyDigest}) {
			return ErrLifecycleProposalChanged
		}
		var publicKey []byte
		var limit int
		if err := tx.QueryRow(ctx, `SELECT public_key, pin_limit FROM lifecycle_evidence_owners WHERE owner=$1 FOR SHARE`, a.Owner).Scan(&publicKey, &limit); err != nil {
			return err
		}
		if !ed25519.Verify(publicKey, message, input.Signature) || a.PinCount > limit || time.Now().Unix() >= a.ValidUntil {
			return errors.New("lifecycle evidence fails producer verification, quota or freshness")
		}
		var previousRevision int64
		var previousSignature []byte
		err = tx.QueryRow(ctx, `SELECT id, revision, signature FROM lifecycle_evidence_receipts
		                        WHERE owner=$1 AND generation=$2 ORDER BY revision DESC LIMIT 1`, a.Owner, a.Generation).
			Scan(&receipt, &previousRevision, &previousSignature)
		if err == nil && a.Revision == previousRevision && bytes.Equal(input.Signature, previousSignature) {
			return nil
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if a.Revision <= previousRevision {
			return errors.New("lifecycle evidence revision is stale or already occupied")
		}
		var existingPins, existingReceipts int64
		if err := tx.QueryRow(ctx, `SELECT coalesce(sum(pin_count),0), count(*) FROM lifecycle_evidence_receipts`).Scan(&existingPins, &existingReceipts); err != nil {
			return err
		}
		if existingPins+int64(a.PinCount) > lifecyclePinPoolLimit || existingReceipts >= lifecycleReceiptPoolLimit {
			return errors.New("lifecycle evidence pool requires reconciliation")
		}
		if err := tx.QueryRow(ctx, `INSERT INTO lifecycle_evidence_receipts
		        (owner,generation,policy_digest,revision,cutoff,valid_until,pin_count,pin_digest,public_key,signature)
		        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING id`,
			a.Owner, a.Generation, a.PolicyDigest, a.Revision, time.Unix(a.Cutoff, 0), time.Unix(a.ValidUntil, 0),
			a.PinCount, sum, publicKey, input.Signature).Scan(&receipt); err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		count, err := tx.CopyFrom(ctx, pgx.Identifier{"lifecycle_evidence_pins"}, []string{"receipt_id", "event_key"},
			pgx.CopyFromSlice(len(ids), func(i int) ([]any, error) { return []any{receipt, ids[i]}, nil }))
		if err != nil {
			return err
		}
		if count != int64(a.PinCount) {
			return errors.New("lifecycle evidence inventory did not commit in full")
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return receipt, nil
}
