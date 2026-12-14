package trust

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type TrustPubkeyLatest = readmodel.TrustPubkeyLatest

// trustPubkeysLatestRebuildLockID serializes every DELETE-all + INSERT rebuild
// of trust_pubkeys_latest across processes (trust_worker snapshot refresh,
// trust promote, worker derivation rebuilds).
//
// Without it two rebuilds in flight at once deadlock on the primary key: the
// second transaction's INSERT of a pubkey has to wait for the first
// transaction's uncommitted INSERT of the same pubkey, and the first
// transaction may be the 4-5 minute snapshot-refresh CTE. In production that
// made ~70% of hourly promote runs die with
// "rebuild trust_pubkeys_latest: canceling statement due to statement timeout"
// and left their stage rows behind (see runtime_promote.go).
//
// The lock is transaction-scoped, so callers should invoke the rebuild as late
// as possible in their transaction to keep the critical section short.
// Arbitrary constant; must not collide with dbmigrate.MigrationAdvisoryLockID.
const trustPubkeysLatestRebuildLockID int64 = 428871060619501585

// RefreshTrustPubkeysLatestTx rebuilds trust_pubkeys_latest inside an existing
// transaction. Used by trust promote so score publication and denormalization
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
	if _, err := tx.Exec(ctx, `DELETE FROM trust_pubkeys_latest`); err != nil {
		return fmt.Errorf("clear trust_pubkeys_latest: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO trust_pubkeys_latest (
			pubkey,
			min_hops,
			is_seed,
			score,
			rank,
			source_run_id,
			computed_at,
			updated_at
		)
		SELECT
			COALESCE(snapshot.pubkey, scores.pubkey) AS pubkey,
			snapshot.min_hops,
			COALESCE(snapshot.is_seed, false) AS is_seed,
			scores.score,
			scores.rank,
			COALESCE(snapshot.source_run_id, scores.run_id) AS source_run_id,
			COALESCE(scores.computed_at, snapshot.refreshed_at) AS computed_at,
			now() AS updated_at
		FROM trust_graph_snapshot snapshot
		FULL OUTER JOIN trust_scores_global scores ON scores.pubkey = snapshot.pubkey
	`); err != nil {
		return fmt.Errorf("rebuild trust_pubkeys_latest: %w", err)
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

const currentTrustRankingPublication = `
	SELECT runs.id, runs.finished_at
	FROM (SELECT run_id FROM trust_scores_global ORDER BY rank LIMIT 1) AS scores
	JOIN trust_runs AS runs ON runs.id = scores.run_id
	WHERE runs.status = 'succeeded'
`

// GetTrustRankingSnapshot reads the publication and the requested keys in the
// same Postgres snapshot. A graph-only refresh cannot advance publication time.
func (s *Trust) GetTrustRankingSnapshot(ctx context.Context, pubkeys []string) (readmodel.TrustRankingSnapshot, error) {
	rows, err := s.pool.Query(ctx, `
		WITH publication AS (`+currentTrustRankingPublication+`)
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

// GetFreshPublishedTrustRanks returns only actual ranked keys from the current
// successful publication. Both the publication and ranks share one snapshot.
func (s *Trust) GetFreshPublishedTrustRanks(ctx context.Context, pubkeys []string) (map[string]int64, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	if len(pubkeys) > 100 {
		return nil, fmt.Errorf("published rank lookup is limited to 100 keys")
	}
	keys := normalizePubkeys(pubkeys)
	ranks := make(map[string]int64, len(keys))
	if len(keys) == 0 {
		return ranks, nil
	}
	rows, err := s.pool.Query(ctx, `
		WITH publication AS MATERIALIZED (`+currentTrustRankingPublication+`)
		SELECT s.pubkey, s.rank
		FROM publication p
		JOIN trust_scores_global s ON s.run_id = p.id AND s.pubkey = ANY($1::text[])
		WHERE p.finished_at BETWEEN statement_timestamp() - interval '3 hours' AND statement_timestamp()
		  AND s.rank > 0
	`, keys)
	if err != nil {
		return nil, fmt.Errorf("read fresh published trust ranks: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var pubkey string
		var rank int64
		if err := rows.Scan(&pubkey, &rank); err != nil {
			return nil, fmt.Errorf("scan fresh published trust rank: %w", err)
		}
		ranks[pubkey] = rank
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read fresh published trust ranks: %w", err)
	}
	return ranks, nil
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
