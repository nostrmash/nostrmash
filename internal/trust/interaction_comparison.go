package trust

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	interactionComparisonRows     = 10_000
	interactionComparisonDeadline = 3 * time.Second
	interactionComparisonLock     = "nostrmash-admin-interaction-rank-comparison"
)

var (
	ErrInteractionComparisonBudget = errors.New("graph exceeds the synchronous interaction comparison budget")
	ErrInteractionComparisonBusy   = errors.New("interaction comparison is already running")
)

// CompareFollowAndInteractionRanks compares complete graphs on an isolated
// small dataset. The row probes, optional refresh and loads share one
// repeatable snapshot so concurrent ingestion cannot outrun admission.
func CompareFollowAndInteractionRanks(ctx context.Context, pool *pgxpool.Pool, topN int, refresh bool) (InteractionRankComparison, error) {
	if pool == nil {
		return InteractionRankComparison{}, fmt.Errorf("postgres pool is required")
	}
	if topN <= 0 {
		topN = 100
	}
	ctx, cancel := context.WithTimeout(ctx, interactionComparisonDeadline)
	defer cancel()

	access := pgx.ReadOnly
	if refresh {
		access = pgx.ReadWrite
	}
	var report InteractionRankComparison
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: access}, func(tx pgx.Tx) error {
		var admitted bool
		if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))", interactionComparisonLock).Scan(&admitted); err != nil {
			return fmt.Errorf("admit interaction comparison: %w", err)
		}
		if !admitted {
			return ErrInteractionComparisonBusy
		}
		if err := admitInteractionComparisonSize(ctx, tx, refresh); err != nil {
			return err
		}
		if refresh {
			if _, err := refreshInteractionEdgeWeightsTx(ctx, tx); err != nil {
				return err
			}
		}
		adjacency, nodes, err := loadFollowAdjacency(ctx, tx)
		if err != nil {
			return err
		}
		interaction, err := loadInteractionWeights(ctx, tx)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		report = compareInteractionGraphRanks(adjacency, nodes, interaction, topN)
		return ctx.Err()
	})
	if err != nil {
		if ctx.Err() != nil {
			return InteractionRankComparison{}, ctx.Err()
		}
		return InteractionRankComparison{}, err
	}
	return report, nil
}

func admitInteractionComparisonSize(ctx context.Context, tx pgx.Tx, refresh bool) error {
	var follows, weights int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM (SELECT 1 FROM follower_edges LIMIT $1) AS bounded
	`, interactionComparisonRows+1).Scan(&follows); err != nil {
		return fmt.Errorf("budget follower edge scan: %w", err)
	}
	if follows > interactionComparisonRows {
		return ErrInteractionComparisonBudget
	}

	// A refresh deletes the previous projection, so size it independently.
	// A read reuses it and must fit both adjacency sets in the same budget.
	remaining := interactionComparisonRows - follows
	weightBudget := remaining
	if refresh {
		weightBudget = interactionComparisonRows
	}
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM (SELECT 1 FROM trust_interaction_edge_weights LIMIT $1) AS bounded
	`, weightBudget+1).Scan(&weights); err != nil {
		return fmt.Errorf("budget interaction edge weights: %w", err)
	}
	if weights > weightBudget {
		return ErrInteractionComparisonBudget
	}
	if !refresh {
		return nil
	}

	// Each source row can generate at most one directed weighted pair, given
	// the primary-key joins in the refresh. Price pre-filter rows too.
	var inputs int
	if err := tx.QueryRow(ctx, `
		SELECT
		  (SELECT count(*) FROM (SELECT 1 FROM reaction_events LIMIT $1) AS bounded) +
		  (SELECT count(*) FROM (SELECT 1 FROM repost_events LIMIT $1) AS bounded) +
		  (SELECT count(*) FROM (SELECT 1 FROM zap_receipts LIMIT $1) AS bounded) +
		  (SELECT count(*) FROM (SELECT 1 FROM thread_edges LIMIT $1) AS bounded)
	`, remaining+1).Scan(&inputs); err != nil {
		return fmt.Errorf("budget interaction refresh inputs: %w", err)
	}
	if inputs > remaining {
		return ErrInteractionComparisonBudget
	}
	return nil
}
