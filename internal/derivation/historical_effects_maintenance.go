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
// before the next phase. The serving maintenance login holds no pruning authority.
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
	serving, bound := lifecycle.ServingFromContext(ctx)
	if h.historicalMaintenancePool == nil || prune || !bound || serving.Generation == 0 {
		return fmt.Errorf("historical closure requires the separate maintenance login and sealed receipt custody")
	}
	err := pgx.BeginFunc(ctx, h.historicalMaintenancePool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='100ms'"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `SELECT historical_maintain_generation($1,$2,'open')`, serving.Generation, serving.Digest)
		return err
	})
	if err != nil {
		return fmt.Errorf("open UTC historical cohorts: %w", err)
	}
	var outcome string
	if err := pgx.BeginFunc(ctx, h.historicalMaintenancePool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='100ms'; SET LOCAL statement_timeout='2s'"); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT historical_maintain_generation($1,$2,'seal')`, serving.Generation, serving.Digest).Scan(&outcome)
	}); err != nil {
		return fmt.Errorf("close historical effect day: %w", err)
	}
	if outcome == "mismatch" {
		return fmt.Errorf("historical effect reconciliation failed")
	}
	return nil
}
