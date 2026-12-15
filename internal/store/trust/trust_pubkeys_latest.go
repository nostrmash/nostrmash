package trust

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type TrustPubkeyLatest = readmodel.TrustPubkeyLatest

// trustPubkeysLatestRebuildLockID serializes publication across the
// trust worker, promotion and manual projection rebuilds. Keep the
// transaction-scoped lock through the delete and upsert of disjoint key sets.
const trustPubkeysLatestRebuildLockID int64 = 428871060619501585

// RefreshTrustPubkeysLatestTx rebuilds trust_pubkeys_latest inside an existing
// transaction. Unchanged rows retain their last material update time.
// Used by trust promote so score publication and denormalization
// commit together. Callers must already hold a consistent view of
// trust_graph_snapshot and trust_scores_global in that transaction.
//
// Acquires trustPubkeysLatestRebuildLockID for the rest of the transaction;
// a concurrent rebuild blocks here instead of on the primary key.
func RefreshTrustPubkeysLatestTx(ctx context.Context, tx pgx.Tx) error {
	if tx == nil {
		return fmt.Errorf("refresh trust_pubkeys_latest: tx is nil")
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, trustPubkeysLatestRebuildLockID); err != nil {
		return fmt.Errorf("lock trust_pubkeys_latest rebuild: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		WITH desired AS MATERIALIZED (
			SELECT COALESCE(snapshot.pubkey, scores.pubkey) AS pubkey,
			       snapshot.min_hops, COALESCE(snapshot.is_seed, false) AS is_seed,
			       scores.score, scores.rank,
			       COALESCE(snapshot.source_run_id, scores.run_id) AS source_run_id,
			       COALESCE(scores.computed_at, snapshot.refreshed_at) AS computed_at
			FROM trust_graph_snapshot snapshot
			FULL OUTER JOIN trust_scores_global scores ON scores.pubkey = snapshot.pubkey
		), vanished AS (
			DELETE FROM trust_pubkeys_latest old
			WHERE NOT EXISTS (SELECT 1 FROM desired n WHERE n.pubkey = old.pubkey)
		)
		INSERT INTO trust_pubkeys_latest (pubkey, min_hops, is_seed, score, rank, source_run_id, computed_at, updated_at)
		SELECT n.pubkey, n.min_hops, n.is_seed, n.score, n.rank, n.source_run_id, n.computed_at, now()
		FROM desired n LEFT JOIN trust_pubkeys_latest old USING (pubkey)
		WHERE old.pubkey IS NULL OR
			(old.min_hops, old.is_seed, old.score, old.rank, old.source_run_id, old.computed_at)
			IS DISTINCT FROM (n.min_hops, n.is_seed, n.score, n.rank, n.source_run_id, n.computed_at)
		ON CONFLICT (pubkey) DO UPDATE SET
			min_hops = EXCLUDED.min_hops, is_seed = EXCLUDED.is_seed,
			score = EXCLUDED.score, rank = EXCLUDED.rank,
			source_run_id = EXCLUDED.source_run_id, computed_at = EXCLUDED.computed_at,
			updated_at = EXCLUDED.updated_at
	`); err != nil {
		return fmt.Errorf("publish changed trust_pubkeys_latest rows: %w", err)
	}
	return nil
}

// RefreshTrustPubkeysLatest rebuilds trust_pubkeys_latest in its own transaction.
func (s *Trust) RefreshTrustPubkeysLatest(ctx context.Context) error {
	if s == nil || s.pool == nil {
		return fmt.Errorf("store is not initialized")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin trust_pubkeys_latest refresh: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := setTrustHeavyStatementTimeout(ctx, tx); err != nil {
		return err
	}
	if err := RefreshTrustPubkeysLatestTx(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit trust_pubkeys_latest refresh: %w", err)
	}
	return nil
}

func (s *Trust) GetTrustPubkeyLatest(ctx context.Context, pubkey string) (TrustPubkeyLatest, error) {
	pubkey = strings.TrimSpace(pubkey)
	if pubkey == "" {
		return TrustPubkeyLatest{}, fmt.Errorf("pubkey is required")
	}
	rows, err := s.GetTrustPubkeysLatest(ctx, []string{pubkey})
	if err != nil {
		return TrustPubkeyLatest{}, err
	}
	row, ok := rows[pubkey]
	if !ok {
		return TrustPubkeyLatest{}, readmodel.ErrNotFound
	}
	return row, nil
}

func (s *Trust) GetTrustPubkeysLatest(ctx context.Context, pubkeys []string) (map[string]TrustPubkeyLatest, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	normalized := normalizePubkeys(pubkeys)
	if len(normalized) == 0 {
		return map[string]TrustPubkeyLatest{}, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT
			pubkey,
			min_hops,
			is_seed,
			score,
			rank,
			source_run_id,
			computed_at,
			updated_at
		FROM trust_pubkeys_latest
		WHERE pubkey = ANY($1)
	`, normalized)
	if err != nil {
		return nil, fmt.Errorf("get trust_pubkeys_latest: %w", err)
	}
	defer rows.Close()

	out := make(map[string]TrustPubkeyLatest, len(normalized))
	for rows.Next() {
		var item TrustPubkeyLatest
		if err := rows.Scan(
			&item.Pubkey,
			&item.MinHops,
			&item.IsSeed,
			&item.Score,
			&item.Rank,
			&item.SourceRunID,
			&item.ComputedAt,
			&item.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan trust_pubkeys_latest: %w", err)
		}
		item.UpdatedAt = item.UpdatedAt.UTC()
		if item.ComputedAt != nil {
			ts := item.ComputedAt.UTC()
			item.ComputedAt = &ts
		}
		out[item.Pubkey] = item
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read trust_pubkeys_latest: %w", err)
	}
	return out, nil
}

// GetTrustRankingSnapshot reads the publication and the requested keys in the
// same Postgres snapshot. A graph-only refresh cannot advance publication time.
func (s *Trust) GetTrustRankingSnapshot(ctx context.Context, pubkeys []string) (readmodel.TrustRankingSnapshot, error) {
	rows, err := s.pool.Query(ctx, `
		WITH publication AS (
			SELECT runs.finished_at
			FROM (SELECT run_id FROM trust_scores_global ORDER BY rank LIMIT 1) AS scores
			JOIN trust_runs AS runs ON runs.id = scores.run_id
			WHERE runs.status = 'succeeded'
		)
		SELECT publication.finished_at,
		       publication.finished_at IS NULL AND (
		           EXISTS (SELECT 1 FROM trust_runs WHERE status = 'pending')
		           OR EXISTS (SELECT 1 FROM trust_runs WHERE status = 'running')
		       ),
		       latest.pubkey,
		       COALESCE(latest.score, 0)
		FROM (VALUES (1)) AS one(dummy)
		LEFT JOIN publication ON true
		LEFT JOIN trust_pubkeys_latest AS latest
		    ON publication.finished_at IS NOT NULL AND latest.pubkey = ANY($1)
	`, normalizePubkeys(pubkeys))
	if err != nil {
		return readmodel.TrustRankingSnapshot{}, fmt.Errorf("get trust ranking snapshot: %w", err)
	}
	defer rows.Close()

	snapshot := readmodel.TrustRankingSnapshot{Scores: make(map[string]float64)}
	for rows.Next() {
		var pubkey *string
		var score float64
		if err := rows.Scan(&snapshot.PublishedAt, &snapshot.Building, &pubkey, &score); err != nil {
			return readmodel.TrustRankingSnapshot{}, fmt.Errorf("scan trust ranking snapshot: %w", err)
		}
		if pubkey != nil {
			snapshot.Scores[*pubkey] = score
		}
	}
	if err := rows.Err(); err != nil {
		return readmodel.TrustRankingSnapshot{}, fmt.Errorf("read trust ranking snapshot: %w", err)
	}
	return snapshot, nil
}

// CountRankedPubkeys returns how many pubkeys currently have a global trust
// rank. Used as the percentile denominator for profile trust summaries.
func (s *Trust) CountRankedPubkeys(ctx context.Context) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, fmt.Errorf("store is not initialized")
	}
	var count int64
	if err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM trust_pubkeys_latest
		WHERE rank IS NOT NULL
	`).Scan(&count); err != nil {
		return 0, fmt.Errorf("count ranked trust pubkeys: %w", err)
	}
	return count, nil
}
