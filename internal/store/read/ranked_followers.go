package read

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const (
	rankedFollowerMaxPage      = 100
	rankedFollowerEdgeBudget   = 2048
	rankedFollowerGlobalProbes = 4096
)

// GetRankedFollowers reads exact top-K from a single graph/score snapshot.
// Small neighborhoods are scored exhaustively. For hubs, the indexed global
// positive-score prefix can establish the top K, but a truncated prefix cannot
// prove a short or zero-score tail complete. No path computes new scores.
func (s *Read) GetRankedFollowers(ctx context.Context, target string, limit int, minPublication time.Time) (readmodel.RankedFollowers, error) {
	out := readmodel.RankedFollowers{}
	if s == nil || s.pool == nil {
		return out, fmt.Errorf("store is not initialized")
	}
	if limit <= 0 || limit > rankedFollowerMaxPage {
		return out, fmt.Errorf("ranked follower page size must be between 1 and %d", rankedFollowerMaxPage)
	}
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `
			WITH publication AS (
				SELECT runs.id, runs.finished_at
				FROM (SELECT run_id FROM trust_scores_global ORDER BY rank LIMIT 1) AS scores
				JOIN trust_runs AS runs ON runs.id = scores.run_id
				WHERE runs.status = 'succeeded'
			)
			SELECT COALESCE(publication.id, 0), publication.finished_at,
			       publication.id IS NULL AND EXISTS (
			           SELECT FROM trust_runs WHERE status IN ('pending', 'running')
			       )
			FROM (VALUES (1)) one(dummy)
			LEFT JOIN publication ON true
		`).Scan(&out.RunID, &out.PublishedAt, &out.Building); err != nil {
			return fmt.Errorf("read follower rank publication: %w", err)
		}
		if out.PublishedAt == nil || out.PublishedAt.Before(minPublication) {
			return nil
		}

		var degree int64
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FROM (
				SELECT follower_pubkey FROM follower_edges
				WHERE followed_pubkey = $1 AND follower_pubkey <> $1 LIMIT $2
			) AS bounded
		`, target, rankedFollowerEdgeBudget+1).Scan(&degree); err != nil {
			return fmt.Errorf("size ranked follower neighborhood: %w", err)
		}
		out.Known = degree > 0
		if degree == 0 {
			if err := tx.QueryRow(ctx, `
				SELECT EXISTS (SELECT FROM profiles_latest WHERE pubkey=$1)
				    OR EXISTS (SELECT FROM contact_lists_latest WHERE pubkey=$1)
				    OR EXISTS (SELECT FROM trust_pubkeys_latest WHERE pubkey=$1)
			`, target).Scan(&out.Known); err != nil {
				return fmt.Errorf("read empty ranked follower target: %w", err)
			}
			out.Total = &degree
			return nil
		}
		var (
			rows pgx.Rows
			err  error
		)
		if degree <= rankedFollowerEdgeBudget {
			out.Total = &degree
			rows, err = tx.Query(ctx, exhaustiveRankedFollowersSQL, target, out.RunID, limit)
		} else {
			rows, err = tx.Query(ctx, indexedRankedFollowersSQL, target, out.RunID, limit, rankedFollowerGlobalProbes)
		}
		if err != nil {
			return fmt.Errorf("read ranked followers: %w", err)
		}
		out.Items, err = pgx.CollectRows(rows, pgx.RowToStructByPos[readmodel.RankedFollower])
		if err != nil {
			return fmt.Errorf("scan ranked followers: %w", err)
		}
		if out.Total == nil && len(out.Items) < limit {
			return readmodel.ErrRankedFollowersBudget
		}
		return nil
	})
	if err != nil {
		return readmodel.RankedFollowers{}, err
	}
	return out, nil
}

// The degree probe already certified the input size in the same snapshot.
// Keep the score join keyed to each follower rather than scanning the global
// ranking to sort a small neighborhood.
const exhaustiveRankedFollowersSQL = `
SELECT e.follower_pubkey, COALESCE(s.score, 0), s.score IS NOT NULL
FROM follower_edges e
LEFT JOIN LATERAL (
    SELECT score FROM trust_scores_global
    WHERE pubkey = e.follower_pubkey AND run_id = $2
    LIMIT 1
) s ON true
WHERE e.followed_pubkey = $1 AND e.follower_pubkey <> $1
ORDER BY COALESCE(s.score, 0) DESC, e.follower_pubkey ASC
LIMIT $3
`

// Publication assigns rank in score-descending, pubkey-ascending order.
// Take the ordinal prefix through the existing rank index before filtering
// positive scores or probing edges. The former score-order index was dropped
// in migration 000066, so sorting by score here would read the full table.
const indexedRankedFollowersSQL = `
WITH candidates AS MATERIALIZED (
    SELECT pubkey, score, run_id, rank
    FROM trust_scores_global
    WHERE rank <= $4
    ORDER BY rank
    LIMIT $4
)
SELECT c.pubkey, c.score, true
FROM candidates c
JOIN LATERAL (
    SELECT 1 FROM follower_edges
    WHERE followed_pubkey = $1 AND follower_pubkey = c.pubkey
    LIMIT 1
) member ON true
WHERE c.run_id = $2 AND c.pubkey <> $1 AND c.score > 0
ORDER BY c.rank
LIMIT $3
`
