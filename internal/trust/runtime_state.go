package trust

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/jobs"
)

func enqueueTrustJobTx(ctx context.Context, tx pgx.Tx, jobType string, payload []byte, idempotencyKey string) (int64, error) {
	var jobID int64
	err := tx.QueryRow(ctx, `
		INSERT INTO jobs (job_type, worker_pool, payload, idempotency_key, max_attempts, run_after)
		VALUES ($1, $2, $3, $4, $5, now())
		RETURNING id
	`, jobType, jobs.WorkerPoolForJobType(jobType), payload, idempotencyKey, 3).Scan(&jobID)
	if err != nil {
		return 0, err
	}
	return jobID, nil
}

func (r *Runtime) markRunFailed(ctx context.Context, runID int64, phase string, failureErr error) {
	if failureErr == nil {
		return
	}
	msg := failureErr.Error()
	_, _ = r.pool.Exec(ctx, `
		UPDATE trust_runs
		SET status = $1,
		    current_phase = NULLIF($2, ''),
		    phase_finished_at = now(),
		    phase_last_error = $3,
		    finished_at = now(),
		    last_error = $3,
		    updated_at = now()
		WHERE id = $4
	`, RunStatusFailed, strings.TrimSpace(phase), msg, runID)
	// A failed run will never be promoted, so its staged scores are dead
	// weight. Production accumulated 124M rows / 43 GB in
	// trust_scores_global_stage from failed promotes before this existed.
	_, _ = r.pool.Exec(ctx, `DELETE FROM trust_scores_global_stage WHERE run_id = $1`, runID)
}

// RecoverDeadPhaseRuns closes active runs left behind when a worker dies before
// reporting a terminal job error. The queue must have exhausted the current
// phase job before the run can be closed.
func (r *Runtime) RecoverDeadPhaseRuns(ctx context.Context) (int64, error) {
	tag, err := r.pool.Exec(ctx, `
		WITH dead_phase AS (
			SELECT run.id,
			       CASE job.job_type
			           WHEN 'trust_sync_graph_redis' THEN 'sync'
			           WHEN 'trust_compute_global_scores' THEN 'compute'
			           WHEN 'trust_compute_neighborhoods' THEN 'neighborhoods'
			           WHEN 'trust_promote_run' THEN 'promote'
			       END AS phase,
			       COALESCE(NULLIF(job.last_error, ''), 'trust phase job dead-lettered') AS failure
			FROM trust_runs run
			JOIN jobs job ON job.id = run.job_id AND job.payload->>'run_id' = run.id::text
			WHERE run.status IN ('pending', 'running')
			  AND run.score_rows_published = 0
			  AND job.worker_pool = 'trust' AND job.status = 'dead'
			  AND job.job_type IN ('trust_sync_graph_redis', 'trust_compute_global_scores',
			                       'trust_compute_neighborhoods', 'trust_promote_run')
			  AND NOT EXISTS (
				SELECT 1 FROM jobs active_job
				WHERE active_job.id IN (run.sync_job_id, run.compute_job_id, run.promote_job_id)
				  AND active_job.status IN ('pending', 'running')
			  )
			FOR UPDATE OF run, job SKIP LOCKED
		)
		UPDATE trust_runs run
		SET status = 'failed', current_phase = dead_phase.phase, finished_at = now(), phase_finished_at = now(),
		    updated_at = now(), last_error = dead_phase.failure, phase_last_error = dead_phase.failure
		FROM dead_phase
		WHERE run.id = dead_phase.id
	`)
	if err != nil {
		return 0, fmt.Errorf("recover trust runs with dead phase jobs: %w", err)
	}
	return tag.RowsAffected(), nil
}

// purgeTerminalStageRowsTx removes trust_scores_global_stage rows left behind by
// runs that already reached a terminal state (e.g. promote failed before the
// per-run cleanup, or the process died between markRunFailed's two statements).
// Cost is bounded by the leaked set via idx_trust_scores_global_stage_run_rank;
// in steady state it is an empty index probe per run_id.
func purgeTerminalStageRowsTx(ctx context.Context, tx pgx.Tx) (int64, error) {
	tag, err := tx.Exec(ctx, `
		DELETE FROM trust_scores_global_stage s
		USING trust_runs r
		WHERE r.id = s.run_id
		  AND r.status IN ($1, $2)
	`, RunStatusSucceeded, RunStatusFailed)
	if err != nil {
		return 0, fmt.Errorf("purge terminal trust score staging rows: %w", err)
	}
	return tag.RowsAffected(), nil
}

func scanRunRow(row interface{ Scan(dest ...any) error }) (Run, error) {
	var out Run
	if err := row.Scan(
		&out.ID,
		&out.DerivationName,
		&out.TargetVersion,
		&out.Status,
		&out.JobID,
		&out.Attempts,
		&out.InputFollowerEdges,
		&out.ScoreRowsPublished,
		&out.RedisSnapshotRef,
		&out.CurrentPhase,
		&out.SyncJobID,
		&out.ComputeJobID,
		&out.PromoteJobID,
		&out.PhaseStartedAt,
		&out.PhaseFinishedAt,
		&out.PhaseLastError,
		&out.StartedAt,
		&out.FinishedAt,
		&out.LastError,
		&out.CreatedAt,
		&out.UpdatedAt,
	); err != nil {
		return Run{}, err
	}
	out.CreatedAt = out.CreatedAt.UTC()
	out.UpdatedAt = out.UpdatedAt.UTC()
	if out.StartedAt != nil {
		ts := out.StartedAt.UTC()
		out.StartedAt = &ts
	}
	if out.FinishedAt != nil {
		ts := out.FinishedAt.UTC()
		out.FinishedAt = &ts
	}
	if out.PhaseStartedAt != nil {
		ts := out.PhaseStartedAt.UTC()
		out.PhaseStartedAt = &ts
	}
	if out.PhaseFinishedAt != nil {
		ts := out.PhaseFinishedAt.UTC()
		out.PhaseFinishedAt = &ts
	}
	return out, nil
}

func (r *Runtime) GetRun(ctx context.Context, runID int64) (Run, error) {
	row := r.pool.QueryRow(ctx, `
		SELECT
			id, derivation_name, target_version, status, job_id, attempts,
			input_follower_edges_count, score_rows_published, redis_snapshot_ref,
			current_phase, sync_job_id, compute_job_id, promote_job_id,
			phase_started_at, phase_finished_at, phase_last_error,
			started_at, finished_at, last_error, created_at, updated_at
		FROM trust_runs
		WHERE id = $1
	`, runID)
	run, err := scanRunRow(row)
	if err != nil {
		return Run{}, fmt.Errorf("get trust run: %w", err)
	}
	return run, nil
}
