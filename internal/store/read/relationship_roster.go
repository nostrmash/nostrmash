package read

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// ReadMutualFollowSnapshot verifies the owner's outgoing candidate set and
// each reciprocal relationship in one read-only snapshot. An owner with more
// than the candidate cap cannot be enumerated as a verified roster.
func (s *Read) ReadMutualFollowSnapshot(ctx context.Context, pubkey string) (readmodel.MutualFollowSnapshot, error) {
	out := readmodel.MutualFollowSnapshot{Pubkeys: []string{}}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return out, fmt.Errorf("begin mutual follow snapshot: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var candidates []string
	var outgoingReady bool
	err = tx.QueryRow(ctx, `
		WITH owner AS MATERIALIZED (
			SELECT `+contactEvidenceSourceColumns+`
			FROM (VALUES ($1::text)) source(pubkey)
			`+contactEvidenceSourceJoins+`
		), candidates AS MATERIALIZED (
			SELECT DISTINCT tag ->> 1 AS pubkey
			FROM owner, jsonb_array_elements(CASE WHEN source_status = 'ready' THEN tags END) tag
			WHERE tag ->> 0 = 'p' AND jsonb_typeof(tag -> 1) = 'string'
			  AND tag ->> 1 <> $1 AND (tag ->> 1) COLLATE "C" ~ '^[0-9a-f]{64}$'
			ORDER BY pubkey
			LIMIT $2 + 1
		)
		SELECT ARRAY(SELECT pubkey FROM candidates ORDER BY pubkey),
		       owner.source_status = 'ready' AND NOT EXISTS (
		           SELECT 1 FROM candidates
		           LEFT JOIN follower_edges fe ON fe.followed_pubkey = candidates.pubkey AND fe.follower_pubkey = $1
		           WHERE NOT owner.contacts_json ? candidates.pubkey
		              OR fe.source_event_id IS DISTINCT FROM owner.event_id
		              OR fe.contact_list_created_at IS DISTINCT FROM owner.created_at
		       )
		FROM owner
	`, pubkey, readmodel.MaxFollowRosterSnapshot).Scan(&candidates, &outgoingReady)
	if err != nil {
		return out, fmt.Errorf("read mutual follow candidates: %w", err)
	}
	switch {
	case len(candidates) > readmodel.MaxFollowRosterSnapshot:
		out.IncompleteReason = "roster_limit"
	case !outgoingReady:
		out.IncompleteReason = "relationship_evidence_pending"
	default:
		pairs := make([]readmodel.FollowPair, len(candidates))
		for i, candidate := range candidates {
			pairs[i] = readmodel.FollowPair{FollowerPubkey: candidate, FollowedPubkey: pubkey}
		}
		for start := 0; start < len(pairs); start += readmodel.MaxFollowEvidencePairs {
			end := min(start+readmodel.MaxFollowEvidencePairs, len(pairs))
			evidence, err := readFollowEvidence(ctx, tx, pairs[start:end])
			if err != nil {
				return out, err
			}
			for _, item := range evidence {
				switch item.Status {
				case "present":
					out.Pubkeys = append(out.Pubkeys, item.FollowerPubkey)
				case "unknown":
					out.IncompleteReason = "relationship_evidence_pending"
				}
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return out, fmt.Errorf("close mutual follow snapshot: %w", err)
	}
	return out, nil
}
