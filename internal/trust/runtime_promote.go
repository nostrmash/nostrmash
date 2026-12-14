package trust

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/metrics"
	storetrust "github.com/nostrmash/nostrmash/internal/store/trust"
)

// trustPromoteStatementTimeout bounds each promote statement. Promote publishes
// a few hundred thousand rows and rebuilds trust_pubkeys_latest, which may
// briefly queue behind the snapshot-refresh rebuild on the same advisory lock;
// the pool default (production 2m) was tight enough that promote failed under
// normal contention and leaked its stage rows.
const trustPromoteStatementTimeout = 10 * time.Minute

func (r *Runtime) executePromoteRun(ctx context.Context, runID int64, snapshotRef string) error {
	started := time.Now()
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin trust promote tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, fmt.Sprintf(
		"SET LOCAL statement_timeout = %d",
		trustPromoteStatementTimeout.Milliseconds(),
	)); err != nil {
		return fmt.Errorf("set trust promote statement_timeout: %w", err)
	}

	var status string
	if err := tx.QueryRow(ctx, `SELECT status FROM trust_runs WHERE id = $1 FOR UPDATE`, runID).Scan(&status); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("trust run %d not found", runID)
		}
		return fmt.Errorf("lock trust run for promote: %w", err)
	}
	if status == RunStatusSucceeded || status == RunStatusFailed {
		metrics.ObserveWorkerJobExecution(jobs.JobTypeTrustPromoteRun, "skipped", time.Since(started))
		metrics.ObserveTrustPhaseDuration(RunPhasePromote, "skipped", time.Since(started))
		return nil
	}

	if _, err := tx.Exec(ctx, `
		UPDATE trust_runs
		SET current_phase = $1,
		    phase_started_at = now(),
		    phase_finished_at = NULL,
		    phase_last_error = NULL,
		    updated_at = now()
		WHERE id = $2
	`, RunPhasePromote, runID); err != nil {
		return fmt.Errorf("mark trust run promote phase: %w", err)
	}

	if _, err := tx.Exec(ctx, `DELETE FROM trust_scores_global`); err != nil {
		return fmt.Errorf("clear previous trust global scores: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO trust_scores_global (
			pubkey,
			score,
			rank,
			run_id,
			derivation_name,
			target_version,
			computed_at,
			created_at,
			updated_at
		)
		SELECT
			pubkey,
			score,
			rank,
			run_id,
			derivation_name,
			target_version,
			computed_at,
			now(),
			now()
		FROM trust_scores_global_stage
		WHERE run_id = $1
		ORDER BY rank ASC
	`, runID)
	if err != nil {
		return fmt.Errorf("publish staged trust global scores: %w", err)
	}
	metrics.AddTrustScoreRowsPublished(tag.RowsAffected())

	// Denormalize hop+score into trust_pubkeys_latest in the same transaction
	// so promote never leaves scores published without a matching latest row.
	if err := storetrust.RefreshTrustPubkeysLatestTx(ctx, tx); err != nil {
		return err
	}

	// Neighborhoods are only published when the opt-in phase ran for this
	// worker. Default-off keeps promote from wiping an older published set
	// when neighborhoods were never computed in this lifecycle.
	if r.enableNeighborhoods {
		if err := r.publishNeighborhoodMembersTx(ctx, tx, runID); err != nil {
			return err
		}
	}

	// Stage rows are only needed until promote publishes them into
	// trust_scores_global. Leaving them forever blew trust_scores_global_stage
	// to tens of GB across many runs. Clear this run's stage in the same
	// transaction. Pre-existing backlog from older runs should be reclaimed
	// with a one-time TRUNCATE/DELETE when no trust promote is in flight —
	// do not DELETE the whole history here (can be 100M+ rows under load).
	if _, err := tx.Exec(ctx, `
		DELETE FROM trust_scores_global_stage
		WHERE run_id = $1
	`, runID); err != nil {
		return fmt.Errorf("clear trust score staging rows after promote: %w", err)
	}

	_, err = tx.Exec(ctx, `
		UPDATE trust_runs
		SET status = $1,
		    redis_snapshot_ref = COALESCE(NULLIF($2, ''), redis_snapshot_ref),
		    phase_finished_at = now(),
		    finished_at = now(),
		    updated_at = now()
		WHERE id = $3
	`, RunStatusSucceeded, snapshotRef, runID)
	if err != nil {
		return fmt.Errorf("mark trust run succeeded in promote: %w", err)
	}

	err = tx.Commit(ctx)
	metrics.ObserveTrustComputeStage("score_publication", time.Since(started), err)
	if err != nil {
		return fmt.Errorf("commit trust promote tx: %w", err)
	}
	// The run is already succeeded. A recount failure must not mark it failed;
	// the next snapshot refresh recounts again.
	recountStarted := time.Now()
	recountErr := storetrust.RecountTrustedFollowerCounts(ctx, r.pool, storetrust.TrustedFollowerPolicy{
		MaxHops:         r.neighborhoodMaxHops,
		UntrustedWeight: r.trustedFollowerUntrustedWeight,
	})
	metrics.ObserveTrustComputeStage("recount_after_publication", time.Since(recountStarted), recountErr)
	if recountErr != nil {
		slog.Error("trusted follower recount after promote failed", "error", recountErr, "run_id", runID)
	}
	metrics.ObserveWorkerJobExecution(jobs.JobTypeTrustPromoteRun, "success", time.Since(started))
	metrics.ObserveTrustPhaseDuration(RunPhasePromote, "success", time.Since(started))
	return nil
}
