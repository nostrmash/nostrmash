package read

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// ReadMutualCandidatePage derives its cursor from a locally authoritative
// signed owner list. Exhaustion refers only to the owner's candidates. The
// caller still owns pending reciprocal checks and decision-time revalidation.
func (s *Read) ReadMutualCandidatePage(ctx context.Context, req readmodel.MutualCandidateRequest) (readmodel.MutualCandidatePage, error) {
	out := readmodel.MutualCandidatePage{Candidates: []readmodel.FollowEvidence{}}
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return out, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	owner, err := readMutualCandidateKeys(ctx, tx, req.OwnerPubkey, req.OwnerEventID, req.After, readmodel.MaxFollowEvidencePairs+1)
	if err != nil {
		return out, err
	}
	out.OwnerEventID, out.IncompleteReason = owner.eventID, owner.reason
	if owner.reason == "" {
		out.Exhausted = len(owner.keys) <= readmodel.MaxFollowEvidencePairs
		keys := owner.keys[:min(len(owner.keys), readmodel.MaxFollowEvidencePairs)]
		pairs := make([]readmodel.FollowPair, len(keys))
		for i, key := range keys {
			pairs[i] = readmodel.FollowPair{FollowerPubkey: key, FollowedPubkey: req.OwnerPubkey}
		}
		if len(pairs) > 0 {
			out.Candidates, err = readFollowEvidence(ctx, tx, pairs)
			if err != nil {
				return out, err
			}
			if len(out.Candidates) != len(pairs) {
				return out, fmt.Errorf("mutual candidate evidence dropped requested pairs")
			}
		}
		if !out.Exhausted {
			out.NextAfter = keys[len(keys)-1]
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return out, err
	}
	return out, nil
}

// RevalidateMutualFollowWitnesses rechecks the full candidate set and each
// reciprocal witness in the same repeatable-read snapshot. Even a formerly
// absent reciprocal witness must remain valid to certify a complete roster.
func (s *Read) RevalidateMutualFollowWitnesses(ctx context.Context, owner, eventID string, witnesses []readmodel.FollowWitness) (readmodel.FollowWitnessValidation, error) {
	out := readmodel.FollowWitnessValidation{Mismatches: []readmodel.FollowWitnessMismatch{}}
	if len(witnesses) > readmodel.MaxMutualRosterCandidates {
		return out, fmt.Errorf("too many mutual candidates")
	}
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return out, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	current, err := readMutualCandidateKeys(ctx, tx, owner, eventID, "", readmodel.MaxMutualRosterCandidates+1)
	if err != nil {
		return out, err
	}
	out.AsOf, out.IncompleteReason = current.asOf, current.reason
	if current.reason == "" {
		keys := make([]string, len(witnesses))
		for i, witness := range witnesses {
			if witness.FollowedPubkey != owner {
				return out, fmt.Errorf("mutual witnesses must follow the roster owner")
			}
			keys[i] = witness.FollowerPubkey
		}
		slices.Sort(keys)
		switch {
		case !slices.Equal(keys, current.keys):
			out.IncompleteReason = "candidate_set_changed"
		case len(witnesses) > 0:
			reciprocal, err := verifyRelationshipWitnesses(ctx, tx, witnesses)
			if err != nil {
				return out, err
			}
			// The owner query fixed the repeatable-read snapshot. The
			// later statement cannot advance its decision timestamp.
			out.Checked, out.Mismatches = reciprocal.Checked, reciprocal.Mismatches
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return out, err
	}
	return out, nil
}

type mutualCandidateKeys struct {
	keys    []string
	eventID string
	asOf    time.Time
	reason  string
}

const readMutualCandidateKeysSQL = `
	WITH owner AS MATERIALIZED (
		SELECT ` + contactEvidenceSourceColumns + `
		FROM (VALUES ($1::text)) source(pubkey)
		` + contactEvidenceSourceJoins + `
	), signed AS MATERIALIZED (
		SELECT DISTINCT (tag ->> 1) COLLATE "C" AS pubkey
		FROM owner, jsonb_array_elements(CASE WHEN source_status = 'ready' AND ($2 = '' OR $2 = event_id) THEN tags END) tag
		WHERE tag ->> 0 = 'p' AND jsonb_typeof(tag -> 1) = 'string'
		  AND (tag ->> 1) COLLATE "C" ~ '^[0-9a-f]{64}$' AND tag ->> 1 <> $1
		ORDER BY pubkey
		LIMIT $4 + 1
	), candidates AS MATERIALIZED (
		SELECT pubkey FROM signed WHERE pubkey > $3 COLLATE "C" ORDER BY pubkey LIMIT $5
	), projected AS MATERIALIZED (
		SELECT value #>> '{}' AS pubkey
		FROM owner, jsonb_array_elements(CASE WHEN source_status = 'ready' AND ($2 = '' OR $2 = event_id) THEN contacts_json END) value
		WHERE jsonb_typeof(value) = 'string'
	)
	SELECT ARRAY(SELECT pubkey FROM candidates ORDER BY pubkey), COALESCE(owner.event_id, ''), statement_timestamp(),
	       CASE
	           WHEN $2 <> '' AND owner.event_id IS DISTINCT FROM $2 THEN 'owner_changed'
	           WHEN owner.source_status <> 'ready' THEN owner.source_status
	           WHEN (SELECT count(*) FROM signed) > $4 THEN 'candidate_limit'
	           WHEN $3 <> '' AND NOT EXISTS (SELECT 1 FROM signed WHERE pubkey = $3) THEN 'invalid_cursor'
	           WHEN EXISTS (SELECT pubkey FROM candidates EXCEPT SELECT pubkey FROM projected)
	             OR EXISTS (
	                 SELECT 1 FROM candidates
	                 LEFT JOIN LATERAL (
	                     SELECT source_event_id, contact_list_created_at FROM follower_edges
	                     WHERE followed_pubkey = candidates.pubkey AND follower_pubkey = $1 LIMIT 1
	                 ) fe ON true
	                 WHERE fe.source_event_id IS DISTINCT FROM owner.event_id
		                    OR fe.contact_list_created_at IS DISTINCT FROM owner.created_at
	             ) THEN 'projection_inconsistent'
	           ELSE ''
	       END
	FROM owner
`

func readMutualCandidateKeys(ctx context.Context, tx pgx.Tx, owner, expectedEvent, after string, limit int) (mutualCandidateKeys, error) {
	var result mutualCandidateKeys
	err := tx.QueryRow(ctx, readMutualCandidateKeysSQL, owner, expectedEvent, after, readmodel.MaxMutualRosterCandidates, limit).
		Scan(&result.keys, &result.eventID, &result.asOf, &result.reason)
	return result, err
}
