package derivation

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

// Reuse the relay window scheduler. Open tomorrow before midnight and close
// at most one date per tick. Transactions for each phase release date locks
// before the next phase. Only a separate scope decision permits pruning.
func (h *Handlers) advanceHistoricalEffects(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()

	var enabled, prune bool
	if err := h.pool.QueryRow(ctx, `
		SELECT EXISTS(SELECT FROM historical_effect_scope),
		       COALESCE((SELECT prune_sealed FROM historical_effect_scope),false)
	`).Scan(&enabled, &prune); err != nil {
		return fmt.Errorf("read historical maintenance scope: %w", err)
	}
	if !enabled {
		return nil
	}
	err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		if err := lifecycle.BindServingTransaction(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='100ms'"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			SELECT historical_open_day((now() AT TIME ZONE 'UTC')::date),
			       historical_open_day((now() AT TIME ZONE 'UTC')::date+1)
		`)
		return err
	})
	if err != nil {
		return fmt.Errorf("open UTC historical cohorts: %w", err)
	}
	var outcome string
	if err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		if err := lifecycle.BindServingTransaction(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='100ms'; SET LOCAL statement_timeout='2s'"); err != nil {
			return err
		}
		var capped bool
		if err := tx.QueryRow(ctx, "SELECT setting::bigint BETWEEN 0 AND 32768 FROM pg_settings WHERE name='temp_file_limit'").Scan(&capped); err != nil {
			return err
		}
		if !capped {
			return fmt.Errorf("historical closure requires a DBA-set temporary-file limit of at most 32 MiB")
		}
		return tx.QueryRow(ctx, "SELECT historical_seal_next()").Scan(&outcome)
	}); err != nil {
		return fmt.Errorf("close historical effect day: %w", err)
	}
	if outcome == "mismatch" {
		return fmt.Errorf("historical effect reconciliation failed")
	}
	if !prune {
		return nil
	}
	return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		if err := lifecycle.BindServingTransaction(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='100ms'; SET LOCAL statement_timeout='1s'"); err != nil {
			return err
		}
		// Select the next incomplete date by its partial index. An
		// interrupted run resumes the next pending family of this date.
		_, err := tx.Exec(ctx, `
			SELECT historical_prune_sealed(d.day, 5000)
			FROM (
				SELECT b.day FROM historical_effect_days b
				JOIN historical_effect_scope s ON s.epoch=b.epoch
				WHERE b.sealed_at IS NOT NULL AND b.evidence_retired_at IS NULL
				  AND b.day<=s.closed_through AND s.prune_sealed ORDER BY b.day LIMIT 1
			) AS d
		`)
		return err
	})
}
