package jobs

import (
	"context"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/maintenance"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

// Metric labels for the two passes.
const (
	searchDocsTrimTarget  = "search_documents_body_trim"
	searchDocsPruneTarget = "search_documents_orphans"
)

// Rows in worker_maintenance_schedule. The trim keeps the name the combined
// pass used, so its existing deadline carries over. Migration 000162 seeds
// the pruning row.
const (
	searchDocsTrimSchedule  = "search_documents"
	searchDocsPruneSchedule = "search_documents_orphans"
)

// SearchDocsGroomer trims stale note bodies and prunes orphaned note
// documents in search_documents. Satisfied by *store.PostgresStore.
type SearchDocsGroomer interface {
	TrimSearchDocumentBodies(ctx context.Context, freshnessBefore time.Time, maxBodyChars, batchLimit int) (int64, bool, error)
	PruneOrphanedSearchDocuments(ctx context.Context, limit int) (int64, bool, error)
}

// SearchDocsRetentionConfig is the narrow projection of
// config.WorkerSearchDocsRetentionConfig the loop needs.
type SearchDocsRetentionConfig struct {
	Enabled      bool
	BodyMaxAge   time.Duration
	BodyMaxChars int
	RunInterval  time.Duration
	BatchLimit   int
}

// RunSearchDocsRetentionLoop periodically grooms search_documents: stale note
// bodies are trimmed (shrinking the generated tsvector and its GIN index) and
// orphaned note documents are pruned. The two passes keep separate
// schedules, so a failing trim does not hold back the pruning.
// Blocks until ctx is done.
func RunSearchDocsRetentionLoop(ctx context.Context, log RetentionLogger, groomer SearchDocsGroomer, pool *pgxpool.Pool, cfg SearchDocsRetentionConfig) {
	if !cfg.Enabled {
		log.Info("search_docs_retention_disabled")
		return
	}
	if cfg.BodyMaxAge <= 0 || cfg.BodyMaxChars <= 0 || cfg.RunInterval <= 0 || cfg.BatchLimit <= 0 {
		log.Error(
			"search_docs_retention_invalid_config",
			"body_max_age", cfg.BodyMaxAge.String(),
			"body_max_chars", cfg.BodyMaxChars,
			"run_interval", cfg.RunInterval.String(),
			"batch_limit", cfg.BatchLimit,
		)
		return
	}
	log.Info(
		"search_docs_retention_enabled",
		"body_max_age", cfg.BodyMaxAge.String(),
		"body_max_chars", cfg.BodyMaxChars,
		"run_interval", cfg.RunInterval.String(),
		"batch_limit", cfg.BatchLimit,
	)

	metrics.SetRetentionInterval(searchDocsTrimTarget, cfg.RunInterval)
	metrics.SetRetentionInterval(searchDocsPruneTarget, cfg.RunInterval)
	var wg sync.WaitGroup
	wg.Go(func() {
		maintenance.RunScheduled(ctx, pool, log, searchDocsPruneSchedule, cfg.RunInterval, func(ctx context.Context) error {
			return runSearchDocsPrune(ctx, log, groomer, cfg)
		})
	})
	maintenance.RunScheduled(ctx, pool, log, searchDocsTrimSchedule, cfg.RunInterval, func(ctx context.Context) error {
		return runSearchDocsTrim(ctx, log, groomer, cfg)
	})
	wg.Wait()
}

func runSearchDocsTrim(ctx context.Context, log RetentionLogger, groomer SearchDocsGroomer, cfg SearchDocsRetentionConfig) error {
	freshnessBefore := time.Now().UTC().Add(-cfg.BodyMaxAge)
	return retentionPages{
		log:          log,
		target:       searchDocsTrimTarget,
		changedEvent: "search_docs_retention_trimmed",
		failedEvent:  "search_docs_retention_trim_failed",
		countField:   "trimmed",
		page: func(ctx context.Context) (int64, bool, error) {
			return groomer.TrimSearchDocumentBodies(ctx, freshnessBefore, cfg.BodyMaxChars, cfg.BatchLimit)
		},
	}.run(ctx)
}

func runSearchDocsPrune(ctx context.Context, log RetentionLogger, groomer SearchDocsGroomer, cfg SearchDocsRetentionConfig) error {
	return runOrphanPages(ctx, log, searchDocsPruneTarget, func(ctx context.Context) (int64, bool, error) {
		return groomer.PruneOrphanedSearchDocuments(ctx, cfg.BatchLimit)
	})
}

// retentionPages drains a cursor-paged retention pass. A page reports
// whether the store has more to scan, because a full page of scanned rows
// may change few of them.
type retentionPages struct {
	log          RetentionLogger
	target       string // metric label
	changedEvent string
	failedEvent  string
	countField   string
	page         func(context.Context) (changed int64, more bool, err error)
}

// Advance until the store reports the end of the keyspace, pacing each
// committed page to share I/O.
func (p retentionPages) run(ctx context.Context) (result error) {
	startedAt := time.Now()
	var pages, totalChanged int64
	defer func() {
		// An invocation may resume from a durable cursor. The wrap counter
		// and committed page totals describe work across worker restarts.
		outcome := "wrapped"
		switch {
		case ctx.Err() != nil && result != nil:
			outcome = "interrupted"
		case result != nil:
			outcome = "error"
		}
		p.log.Info("retention_scan_invocation", "target", p.target, "result", outcome,
			"committed_pages", pages, "changed_rows", totalChanged,
			"elapsed_ms", time.Since(startedAt).Milliseconds())
	}()
	for ctx.Err() == nil {
		changed, more, err := p.page(ctx)
		if err != nil {
			if ctx.Err() == nil {
				metrics.IncRetentionPurgeRun(p.target, "error")
				p.log.Error(p.failedEvent, "target", p.target, "error", err)
			}
			return err
		}
		metrics.IncRetentionPurgeRun(p.target, "ok")
		metrics.AddRetentionPurgedRows(p.target, changed)
		pages++
		totalChanged += changed
		if changed > 0 {
			p.log.Info(p.changedEvent, "target", p.target, p.countField, changed)
		}
		if !more {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retentionCatchupPause):
		}
	}
	return ctx.Err()
}

// A sparse page may contain no orphans, so the store decides when the pass
// is done.
func runOrphanPages(ctx context.Context, log RetentionLogger, target string, page func(context.Context) (int64, bool, error)) error {
	return retentionPages{
		log:          log,
		target:       target,
		changedEvent: "orphan_retention_pruned",
		failedEvent:  "orphan_retention_failed",
		countField:   "deleted",
		page:         page,
	}.run(ctx)
}
