package jobs

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/maintenance"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

const appliedStatDeltasRetentionTarget = "applied_stat_deltas"

// AppliedStatDeltasRetentionPurger deletes orphaned applied_stat_deltas
// ledger rows (see docs/design/incremental-author-stats.md). Satisfied by
// *store.PostgresStore.
type AppliedStatDeltasRetentionPurger interface {
	PruneOrphanedAppliedStatDeltas(ctx context.Context, appliedBefore time.Time, limit int) (int64, bool, error)
}

// AppliedStatDeltasRetentionConfig is the narrow projection of
// config.WorkerAppliedStatDeltasRetentionConfig the loop needs.
type AppliedStatDeltasRetentionConfig struct {
	Enabled          bool
	GracePeriod      time.Duration
	RunInterval      time.Duration
	DeleteBatchLimit int
}

// RunAppliedStatDeltasRetentionLoop periodically prunes applied_stat_deltas
// ledger rows whose source event has already been deleted (see the doc
// comment on the underlying store method for why this is the only safe
// pruning condition — a live event's ledger rows must never be pruned early,
// since a future retention purge may still need them to gate a decrement).
// Uses the shared auto-pacing drain. Blocks until ctx is done.
func RunAppliedStatDeltasRetentionLoop(ctx context.Context, log RetentionLogger, purger AppliedStatDeltasRetentionPurger, pool *pgxpool.Pool, cfg AppliedStatDeltasRetentionConfig) {
	if !cfg.Enabled {
		log.Info("applied_stat_deltas_retention_disabled")
		return
	}
	if cfg.GracePeriod <= 0 || cfg.RunInterval <= 0 || cfg.DeleteBatchLimit <= 0 {
		log.Error(
			"applied_stat_deltas_retention_invalid_config",
			"grace_period", cfg.GracePeriod.String(),
			"run_interval", cfg.RunInterval.String(),
			"delete_batch_limit", cfg.DeleteBatchLimit,
		)
		return
	}
	log.Info(
		"applied_stat_deltas_retention_enabled",
		"grace_period", cfg.GracePeriod.String(),
		"run_interval", cfg.RunInterval.String(),
		"delete_batch_limit", cfg.DeleteBatchLimit,
	)

	metrics.SetRetentionInterval(appliedStatDeltasRetentionTarget, cfg.RunInterval)
	maintenance.RunScheduled(ctx, pool, log, appliedStatDeltasRetentionTarget, cfg.RunInterval, func(ctx context.Context) error {
		return runAppliedStatDeltasRetentionDrain(ctx, log, purger, cfg)
	})
}

func runAppliedStatDeltasRetentionDrain(ctx context.Context, log RetentionLogger, purger AppliedStatDeltasRetentionPurger, cfg AppliedStatDeltasRetentionConfig) error {
	cutoff := time.Now().UTC().Add(-cfg.GracePeriod)
	return runOrphanPages(ctx, log, appliedStatDeltasRetentionTarget, func(ctx context.Context) (int64, bool, error) {
		return purger.PruneOrphanedAppliedStatDeltas(ctx, cutoff, cfg.DeleteBatchLimit)
	})
}
