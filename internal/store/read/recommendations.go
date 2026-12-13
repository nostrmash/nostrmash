package read

import (
	"context"
	"fmt"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// The current scores have a (score DESC, pubkey ASC) index. Bound the
// candidate prefix before doing per-key profile and moderation lookups.
const globalRecommendationCandidates = 1000

func (s *Read) GetGlobalRecommendations(ctx context.Context, limit int) (readmodel.Recommendations, error) {
	out := readmodel.Recommendations{Items: []readmodel.Recommendation{}}
	if s == nil || s.pool == nil || limit < 1 || limit > 100 {
		return out, fmt.Errorf("invalid global recommendation read")
	}
	rows, err := s.pool.Query(ctx, `
		WITH publication AS MATERIALIZED (
			SELECT r.id, r.finished_at
			FROM (SELECT run_id FROM trust_scores_global ORDER BY rank LIMIT 1) s
			JOIN trust_runs r ON r.id=s.run_id AND r.status='succeeded'
		), candidates AS MATERIALIZED (
			SELECT s.pubkey, s.score, s.run_id FROM trust_scores_global s
			WHERE s.score > 0
			ORDER BY s.score DESC, s.pubkey ASC
			LIMIT $1
		)
		SELECT p.id, p.finished_at,
			p.id IS NULL AND EXISTS (SELECT FROM trust_runs WHERE status IN ('pending', 'running')),
			item.pubkey, item.score
		FROM (VALUES (1)) one(dummy)
		LEFT JOIN publication p ON true
		LEFT JOIN LATERAL (
			SELECT c.pubkey, c.score FROM candidates c
			WHERE c.run_id=p.id AND c.score < 'Infinity'::double precision
				AND c.pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
				AND (SELECT true FROM profiles_latest WHERE pubkey=c.pubkey LIMIT 1)
				AND (SELECT true FROM spam_accounts WHERE pubkey=c.pubkey LIMIT 1) IS NULL
			ORDER BY c.score DESC, c.pubkey ASC
			LIMIT $2
		) item ON true
		ORDER BY item.score DESC, item.pubkey ASC
	`, globalRecommendationCandidates, limit)
	if err != nil {
		return out, fmt.Errorf("read recommendation candidates: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var runID *int64
		var key *string
		var score *float64
		if err := rows.Scan(&runID, &out.PublishedAt, &out.Building, &key, &score); err != nil {
			return readmodel.Recommendations{}, err
		}
		if runID != nil {
			out.RunID = *runID
		}
		if key != nil {
			out.Items = append(out.Items, readmodel.Recommendation{Pubkey: *key, Rank: *score})
		}
	}
	return out, rows.Err()
}
