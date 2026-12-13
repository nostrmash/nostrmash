package read

import (
	"context"
	"fmt"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// The cap bounds even a hub that has millions of indexed edges. A cap hit
// never becomes a count. A future verified counter may cover those hubs.
const observedAudienceEdgeBudget = 4096

// GetObservedAudience counts the locally projected graph in one statement
// snapshot. It deliberately does not rely on legacy persisted counters.
func (s *Read) GetObservedAudience(ctx context.Context, key string) (readmodel.AudienceCount, error) {
	out := readmodel.AudienceCount{}
	if s == nil || s.pool == nil {
		return out, fmt.Errorf("store is not initialized")
	}
	var candidates, count int64
	var known bool
	err := s.pool.QueryRow(ctx, `
		WITH incoming AS (
			SELECT follower_pubkey FROM follower_edges
			WHERE followed_pubkey = $1
			ORDER BY follower_pubkey
			LIMIT $2
		)
		SELECT count(*), count(*) FILTER (
			WHERE follower_pubkey <> $1 AND follower_pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
		), EXISTS (SELECT FROM profiles_latest WHERE pubkey = $1)
			OR EXISTS (SELECT FROM contact_lists_latest WHERE pubkey = $1),
			statement_timestamp()
		FROM incoming
	`, key, observedAudienceEdgeBudget+1).Scan(&candidates, &count, &known, &out.ObservedAt)
	if err != nil {
		return readmodel.AudienceCount{}, fmt.Errorf("read observed audience: %w", err)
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
	return out, nil
}
