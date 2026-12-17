package read

import (
	"context"
	"fmt"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// The direct-read cap bounds the cost of checking an uncertified target.
const observedAudienceEdgeBudget = 4096

// GetLocalAudience counts the locally projected graph in one statement
// snapshot. Large targets can use independently certified counter baselines.
func (s *Read) GetLocalAudience(ctx context.Context, key string) (readmodel.AudienceCount, *int64, error) {
	out := readmodel.AudienceCount{}
	if s == nil || s.pool == nil {
		return out, nil, fmt.Errorf("store is not initialized")
	}
	var candidates, count int64
	var known, enrolled bool
	var certifiedCount *int64
	var certifiedAt *time.Time
	var follows *int64
	err := s.pool.QueryRow(ctx, `
		WITH certificate AS MATERIALIZED (
			SELECT follower_count, certified_at FROM observed_follower_certificates WHERE pubkey = $1
		), incoming AS (
			SELECT count(*) AS candidates, count(*) FILTER (
				WHERE follower_pubkey <> $1 AND follower_pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
			) AS valid
			FROM (
				SELECT follower_pubkey FROM follower_edges
				WHERE followed_pubkey = $1
				  AND NOT EXISTS (SELECT FROM certificate WHERE follower_count IS NOT NULL)
				ORDER BY follower_pubkey
				LIMIT $2
			) bounded
		), owner AS MATERIALIZED (
			SELECT `+contactEvidenceSourceColumns+`
			FROM (VALUES ($1::text)) source(pubkey)
			`+contactEvidenceSourceJoins+`
		)
		SELECT candidates, valid, (SELECT follower_count FROM certificate),
			(SELECT certified_at FROM certificate), EXISTS (SELECT FROM certificate),
			EXISTS (SELECT FROM profiles_latest WHERE pubkey = $1)
			OR EXISTS (SELECT FROM contact_lists_latest WHERE pubkey = $1),
			statement_timestamp(),
			(SELECT count(DISTINCT tag ->> 1)
			 FROM jsonb_array_elements((SELECT tags FROM owner WHERE source_status = 'ready')) tag
			 WHERE tag ->> 0 = 'p' AND jsonb_typeof(tag -> 1) = 'string'
			   AND tag ->> 1 <> $1 AND (tag ->> 1) COLLATE "C" ~ '^[0-9a-f]{64}$'
			 HAVING EXISTS (SELECT FROM owner WHERE source_status = 'ready'))
		FROM incoming
	`, key, observedAudienceEdgeBudget+1).Scan(&candidates, &count, &certifiedCount, &certifiedAt, &enrolled, &known, &out.ObservedAt, &follows)
	if err != nil {
		return readmodel.AudienceCount{}, nil, fmt.Errorf("read observed audience: %w", err)
	}
	out.Policy = "local-valid-projected-edges-v1"
	switch {
	case certifiedCount != nil:
		out.Status = readmodel.AudienceReady
		out.Count = certifiedCount
		out.ComputedAt = certifiedAt
	case candidates > observedAudienceEdgeBudget && enrolled:
		out.Status = readmodel.AudiencePending
		out.Reason = "counter_verification"
	case candidates > observedAudienceEdgeBudget:
		out.Status = readmodel.AudienceUnavailable
		out.Reason = "edge_budget"
	case count == 0 && !known:
		out.Status = readmodel.AudienceUnknown
		out.Reason = "unassessed_target"
	default:
		out.Status = readmodel.AudienceReady
		out.Count = &count
		out.ComputedAt = out.ObservedAt
	}
	return out, follows, nil
}
