package jobs

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/maintenance"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

const (
	searchDocsTrimTarget  = "search_documents_body_trim"
	searchDocsPruneTarget = "search_documents_orphans"
)

// SearchDocsGroomer trims stale note bodies and prunes orphaned note
// documents in search_documents. Satisfied by *store.PostgresStore.
type SearchDocsGroomer interface {
	TrimSearchDocumentBodies(ctx context.Context, freshnessBefore time.Time, maxBodyChars, batchLimit int) (int64, error)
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
// orphaned note documents are pruned. Uses the shared auto-pacing drain.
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
	maintenance.RunScheduled(ctx, pool, log, "search_documents", cfg.RunInterval, func(ctx context.Context) error {
		return runSearchDocsRetentionDrain(ctx, log, groomer, cfg)
	})
}

func runSearchDocsRetentionDrain(ctx context.Context, log RetentionLogger, groomer SearchDocsGroomer, cfg SearchDocsRetentionConfig) error {
	freshnessBefore := time.Now().UTC().Add(-cfg.BodyMaxAge)
	trim := retentionDrain{
		log:          log,
		metricTarget: searchDocsTrimTarget,
		batchLimit:   cfg.BatchLimit,
		purgedEvent:  "search_docs_retention_trimmed",
		failedEvent:  "search_docs_retention_trim_failed",
		catchupEvent: "search_docs_retention_trim_catchup",
		purge: func(ctx context.Context) (int64, []any, error) {
			trimmed, err := groomer.TrimSearchDocumentBodies(ctx, freshnessBefore, cfg.BodyMaxChars, cfg.BatchLimit)
			return trimmed, nil, err
		},
	}
	if err := trim.runCycle(ctx); err != nil {
		return err
	}
	return runOrphanPages(ctx, log, searchDocsPruneTarget, func(ctx context.Context) (int64, bool, error) {
		return groomer.PruneOrphanedSearchDocuments(ctx, cfg.BatchLimit)
	})
}

// A sparse page may contain no orphans. Advance until the store reports
// the end of the keyspace, pacing each committed page to share I/O.
func runOrphanPages(ctx context.Context, log RetentionLogger, target string, page func(context.Context) (int64, bool, error)) error {
	for ctx.Err() == nil {
		deleted, more, err := page(ctx)
		if err != nil {
			if ctx.Err() == nil {
				metrics.IncRetentionPurgeRun(target, "error")
				log.Error("orphan_retention_failed", "target", target, "error", err)
			}
			return err
		}
		metrics.IncRetentionPurgeRun(target, "ok")
		metrics.AddRetentionPurgedRows(target, deleted)
		if deleted > 0 {
			log.Info("orphan_retention_pruned", "target", target, "deleted", deleted)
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
