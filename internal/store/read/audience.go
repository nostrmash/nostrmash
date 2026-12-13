package read

import (
	"context"
	"fmt"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// The cap bounds even a hub that has millions of indexed edges. A cap hit
// never becomes a count. A future verified counter may cover those hubs.
const observedAudienceEdgeBudget = 4096

// GetLocalAudience counts the locally projected graph in one statement
// snapshot. It deliberately does not rely on legacy persisted counters.
func (s *Read) GetLocalAudience(ctx context.Context, key string) (readmodel.AudienceCount, *int64, error) {
	out := readmodel.AudienceCount{}
	if s == nil || s.pool == nil {
		return out, nil, fmt.Errorf("store is not initialized")
	}
	var candidates, count int64
	var known bool
	var follows *int64
	err := s.pool.QueryRow(ctx, `
		WITH incoming AS (
			SELECT follower_pubkey FROM follower_edges
			WHERE followed_pubkey = $1
			ORDER BY follower_pubkey
			LIMIT $2
		), owner AS MATERIALIZED (
			SELECT `+contactEvidenceSourceColumns+`
			FROM (VALUES ($1::text)) source(pubkey)
			`+contactEvidenceSourceJoins+`
		)
		SELECT count(*), count(*) FILTER (
			WHERE follower_pubkey <> $1 AND follower_pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
		), EXISTS (SELECT FROM profiles_latest WHERE pubkey = $1)
			OR EXISTS (SELECT FROM contact_lists_latest WHERE pubkey = $1),
			statement_timestamp(),
			(SELECT count(DISTINCT tag ->> 1)
			 FROM jsonb_array_elements((SELECT tags FROM owner WHERE source_status = 'ready')) tag
			 WHERE tag ->> 0 = 'p' AND jsonb_typeof(tag -> 1) = 'string'
			   AND tag ->> 1 <> $1 AND (tag ->> 1) COLLATE "C" ~ '^[0-9a-f]{64}$'
			 HAVING EXISTS (SELECT FROM owner WHERE source_status = 'ready'))
		FROM incoming
	`, key, observedAudienceEdgeBudget+1).Scan(&candidates, &count, &known, &out.ObservedAt, &follows)
	if err != nil {
		return readmodel.AudienceCount{}, nil, fmt.Errorf("read observed audience: %w", err)
	}
	out.Policy = "local-valid-projected-edges-v1"
	switch {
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
