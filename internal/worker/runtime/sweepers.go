package runtime

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/meili"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

// RunAuthorAnalyticsSweeperLoop drains the
// pending_author_analytics_recomputes queue produced by
// derive_event_bundle. It plays the role of "deferred per-author
// projection rebuild" so the per-event bundle stays fast even for hot
// pubkeys receiving high-frequency reactions/reposts/zaps.
//
// Multiple sweeper goroutines can run in parallel — claims use FOR
// UPDATE SKIP LOCKED so they never block each other, and the per-pubkey
// advisory lock inside projectAuthorAnalyticsForPubkey serializes any
// remaining cross-worker conflicts (which should be rare given each
// pubkey is claimed by exactly one sweeper at a time).
func RunAuthorAnalyticsSweeperLoop(
	ctx context.Context,
	log Logger,
	handlers *derivation.Handlers,
	cfg config.WorkerAuthorAnalyticsSweeperConfig,
	workerIdx int,
) {
	if handlers == nil {
		log.Error("author_analytics_sweeper_no_handlers", "worker_idx", workerIdx)
		return
	}
	if !cfg.Enabled || cfg.Interval <= 0 || cfg.BatchSize <= 0 {
		return
	}
	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if workerIdx == 0 {
				reportAuthorAnalyticsBacklog(ctx, log, handlers)
				purgeProjectionlessPending(ctx, log, handlers)
			}
			started := time.Now()
			processed, err := handlers.DrainPendingAuthorAnalyticsBatchWithTimeout(ctx, cfg.BatchSize, cfg.RebuildTimeout)
			outcome := "ok"
			if err != nil {
				outcome = "error"
				log.Error(
					"author_analytics_sweeper_batch_failed",
					"worker_idx", workerIdx,
					"processed", processed,
					"error", err,
				)
			}
			metrics.ObserveAuthorAnalyticsSweeperBatch(outcome, processed, time.Since(started))
			// When the queue is hot, drain back-to-back without sleeping until
			// a batch returns fewer rows than the limit. This lets the sweeper
			// catch up after a burst without waiting cfg.Interval between
			// every batch.
			for err == nil && processed >= cfg.BatchSize {
				select {
				case <-ctx.Done():
					return
				default:
				}
				started = time.Now()
				processed, err = handlers.DrainPendingAuthorAnalyticsBatchWithTimeout(ctx, cfg.BatchSize, cfg.RebuildTimeout)
				outcome = "ok"
				if err != nil {
					outcome = "error"
					log.Error(
						"author_analytics_sweeper_batch_failed",
						"worker_idx", workerIdx,
						"processed", processed,
						"error", err,
					)
				}
				metrics.ObserveAuthorAnalyticsSweeperBatch(outcome, processed, time.Since(started))
			}
		}
	}
}

// RunMeilisearchSweeperLoop drains the pending_meilisearch_syncs queue
// produced by derive_event_bundle. It plays the role of "deferred search
// index update" so per-event bundle latency is not dominated by the
// 30-second per-event Meili sync timeout.
//
// Multiple sweepers can publish independent leased batches concurrently.
func RunMeilisearchSweeperLoop(
	ctx context.Context,
	log Logger,
	handlers *derivation.Handlers,
	cfg config.WorkerMeilisearchSweeperConfig,
	workerIdx int,
) {
	if handlers == nil {
		log.Error("meilisearch_sweeper_no_handlers", "worker_idx", workerIdx)
		return
	}
	if !cfg.Enabled || cfg.Interval <= 0 || cfg.BatchSize <= 0 {
		return
	}
	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sweepMeilisearchBacklog(ctx, log, handlers, cfg, workerIdx)
		}
	}
}

// meilisearchIndexRetentionInterval is how often aged note documents are
// purged from the Meilisearch notes index. The purge is one delete-by-filter
// task per tick, so a few ticks a day is plenty — the horizon itself
// (indexedNotesMaxAge) moves only with wall-clock time.
const meilisearchIndexRetentionInterval = 6 * time.Hour

// RunMeilisearchIndexRetentionLoop keeps the notes index bounded to its
// designed age window. FullSync never indexes notes older than the horizon,
// but incremental syncs add every fresh note and nothing deleted them as
// they aged, so the live index grew without bound between full rebuilds and
// Meilisearch's per-commit CPU cost (proportional to index size) grew with
// it. Runs an immediate purge on startup, then ticks.
func RunMeilisearchIndexRetentionLoop(ctx context.Context, log Logger, client *meili.Client, pool *pgxpool.Pool) {
	if client == nil || !client.Enabled() {
		return
	}
	purge := func() {
		started := time.Now()
		deleted, err := client.PurgeAgedNotes(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Error("meilisearch_index_retention_failed", "error", err, "duration_s", time.Since(started).Seconds())
		} else {
			log.Info(
				"meilisearch_index_retention_purged",
				"deleted_documents", deleted,
				"duration_s", time.Since(started).Seconds(),
			)
		}
		if ctx.Err() != nil {
			return
		}
		started = time.Now()
		rare, err := client.PurgeRareHashtags(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Error("meilisearch_hashtag_retention_failed", "error", err, "duration_s", time.Since(started).Seconds())
		} else if rare > 0 {
			log.Info(
				"meilisearch_hashtag_retention_purged",
				"deleted_documents", rare,
				"duration_s", time.Since(started).Seconds(),
			)
		}
		if pool == nil || ctx.Err() != nil {
			return
		}
		started = time.Now()
		unnamed, ran, err := client.PurgeNamelessProfilesOnce(ctx, pool)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Error("meilisearch_profile_retention_failed", "error", err, "duration_s", time.Since(started).Seconds())
			return
		}
		if !ran {
			return
		}
		log.Info(
			"meilisearch_profile_retention_purged",
			"deleted_documents", unnamed,
			"duration_s", time.Since(started).Seconds(),
		)
	}
	purge()
	ticker := time.NewTicker(meilisearchIndexRetentionInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			purge()
		}
	}
}

// sweepMeilisearchBacklog drains until neither kind fills a batch.
// Profiles run every pass. Notes run only when a full note batch is
// waiting or the oldest note has waited out the sweeper interval: the
// notes commit costs roughly the same for a few dozen documents as for
// a full batch, and paying it on every profile pass was most of the lag.
// The backlog gauge is published between passes. While this loop used to
// stay inside one ticker firing, the gauge froze for the whole catch-up.
func sweepMeilisearchBacklog(
	ctx context.Context,
	log Logger,
	handlers *derivation.Handlers,
	cfg config.WorkerMeilisearchSweeperConfig,
	workerIdx int,
) {
	if workerIdx == 0 {
		reportMeilisearchBacklogGauge(ctx, log, handlers)
	}
	// notesBlocked stops a failed note batch from being retried on every
	// profile iteration of this pass. The profile queue is the large one;
	// returning here used to leave both kinds stuck until the next tick.
	notesBlocked := false
	for {
		if err := ctx.Err(); err != nil {
			return
		}
		notePicked := 0
		if !notesBlocked {
			due, err := handlers.IndexedNoteSyncDue(ctx, cfg.BatchSize, cfg.Interval)
			if err != nil {
				log.Error("meilisearch_sweeper_note_stats_failed", "worker_idx", workerIdx, "error", err)
				notesBlocked = true
			} else if due {
				var batchErr error
				notePicked, batchErr = runMeilisearchBatch(ctx, log, handlers, cfg, workerIdx, true)
				if batchErr != nil {
					notePicked = 0
					notesBlocked = true
				}
			}
		}
		profilePicked, err := runMeilisearchBatch(ctx, log, handlers, cfg, workerIdx, false)
		if err != nil {
			return
		}
		if workerIdx == 0 {
			reportMeilisearchBacklogGauge(ctx, log, handlers)
		}
		if profilePicked < cfg.BatchSize && notePicked < cfg.BatchSize {
			return
		}
	}
}

func runMeilisearchBatch(
	ctx context.Context,
	log Logger,
	handlers *derivation.Handlers,
	cfg config.WorkerMeilisearchSweeperConfig,
	workerIdx int,
	notes bool,
) (int, error) {
	kind := "profiles"
	if notes {
		kind = "notes"
	}
	started := time.Now()
	synced, picked, err := drainMeilisearchSyncBatch(ctx, handlers, cfg, notes)
	outcome := "ok"
	if err != nil {
		outcome = "error"
		log.Error(
			"meilisearch_sweeper_batch_failed",
			"worker_idx", workerIdx,
			"kind", kind,
			"processed", synced,
			"error", err,
		)
	}
	metrics.ObserveMeilisearchSweeperBatch(outcome, synced, time.Since(started))
	return picked, err
}

// drainMeilisearchSyncBatch wraps one kind's claim+sync with a hard
// per-call deadline (cfg.BatchTimeout), not just the Meilisearch HTTP
// portion that meili.SyncEventsBatch already bounds internally. See
// WorkerMeilisearchSweeperConfig's doc comment: without this, a stall
// anywhere else in the call path (e.g. the claim transaction) has no
// backstop and can wedge the goroutine indefinitely with no error ever
// logged. A zero/negative BatchTimeout disables the wrapper (used by
// tests that don't set it).
func drainMeilisearchSyncBatch(ctx context.Context, handlers *derivation.Handlers, cfg config.WorkerMeilisearchSweeperConfig, notes bool) (int, int, error) {
	type result struct {
		synced int
		picked int
		err    error
	}
	call := func(callCtx context.Context) (int, int, error) {
		if notes {
			return handlers.DrainPendingNoteMeilisearchSyncBatch(callCtx, cfg.BatchSize)
		}
		return handlers.DrainPendingProfileMeilisearchSyncBatch(callCtx, cfg.BatchSize)
	}
	if cfg.BatchTimeout <= 0 {
		return call(ctx)
	}
	// Same watchdog as runWithBatchTimeout: the Meilisearch call runs on
	// its own goroutine so a stuck claim cannot pin the sweeper past the
	// deadline. The in-flight call is left to finish; its result is dropped.
	callCtx, cancel := context.WithTimeout(ctx, cfg.BatchTimeout)
	defer cancel()
	resCh := make(chan result, 1)
	go func() {
		synced, picked, err := call(callCtx)
		resCh <- result{synced: synced, picked: picked, err: err}
	}()
	select {
	case res := <-resCh:
		return res.synced, res.picked, res.err
	case <-callCtx.Done():
		return 0, 0, fmt.Errorf("meilisearch sweeper batch exceeded %s hard timeout: %w", cfg.BatchTimeout, callCtx.Err())
	}
}

// runWithBatchTimeout bounds fn by a real wall-clock timeout when
// timeout > 0. fn runs in its own goroutine so the deadline is enforced
// even if fn (or something deep in its call graph) never checks
// ctx.Done() — passing a context.WithTimeout ctx into fn is not
// sufficient on its own, since context cancellation only takes effect at
// points that actively select on it, and the production hang this guards
// against was precisely a call that never returned despite an
// already-canceled context reaching it.
//
// On timeout, fn's goroutine is left running and its result is discarded
// when it eventually completes (resCh is buffered so that send never
// blocks); this trades a bounded goroutine leak per stall for guaranteeing
// the sweeper loop itself is never wedged. A zero/negative timeout runs fn
// on the caller's context unmodified with no goroutine indirection.
func runWithBatchTimeout(ctx context.Context, timeout time.Duration, fn func(context.Context) (int, error)) (int, error) {
	if timeout <= 0 {
		return fn(ctx)
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	type result struct {
		processed int
		err       error
	}
	resCh := make(chan result, 1)
	go func() {
		processed, err := fn(callCtx)
		resCh <- result{processed, err}
	}()

	select {
	case res := <-resCh:
		return res.processed, res.err
	case <-callCtx.Done():
		return 0, fmt.Errorf("meilisearch sweeper batch exceeded %s hard timeout: %w", timeout, callCtx.Err())
	}
}

// purgeProjectionlessPending removes gift-wrap-only pubkeys in
// bounded batches until a batch deletes nothing. That last batch is
// the real authors, which the per-pubkey rebuild still owns.
func purgeProjectionlessPending(ctx context.Context, log Logger, handlers *derivation.Handlers) {
	for {
		if err := ctx.Err(); err != nil {
			return
		}
		deleted, err := handlers.PurgeProjectionlessPending(ctx, 0)
		if err != nil {
			log.Error("projectionless_pending_purge_failed", "error", err)
			return
		}
		if deleted == 0 {
			return
		}
	}
}

func reportAuthorAnalyticsBacklog(ctx context.Context, log Logger, handlers *derivation.Handlers) {
	backlog, oldestAge, err := handlers.PendingAuthorAnalyticsBacklog(ctx)
	if err != nil {
		log.Error("author_analytics_sweeper_backlog_gauge_failed", "error", err)
		return
	}
	metrics.SetAuthorAnalyticsBacklog(backlog, oldestAge)
}

func reportProfileStatsBacklog(ctx context.Context, log Logger, handlers *derivation.Handlers) {
	backlog, oldestAge, err := handlers.PendingProfileStatsBacklog(ctx)
	if err != nil {
		log.Error("profile_stats_sweeper_backlog_gauge_failed", "error", err)
		return
	}
	metrics.SetProfileStatsBacklog(backlog, oldestAge)
}

// reportMeilisearchBacklogGauge publishes the pending Meilisearch sync backlog
// and oldest-entry age to Prometheus. Failures are logged and swallowed so a
// transient DB hiccup never wedges the sweeper.
func reportMeilisearchBacklogGauge(ctx context.Context, log Logger, handlers *derivation.Handlers) {
	backlog, oldestAge, err := handlers.PendingMeilisearchSyncStats(ctx)
	if err != nil {
		log.Error("meilisearch_sweeper_backlog_gauge_failed", "error", err)
		return
	}
	metrics.SetMeilisearchSyncBacklog(backlog, oldestAge.Seconds())
}

// Consecutive full repair batches should leave dispatch time for foreground
// queries. A single worker still has capacity for up to 133 repairs/s with
// the production ten-item batch, and short ordinary sweeps are unchanged.
const profileStatsFullBatchInterval = 75 * time.Millisecond

// RunProfileStatsSweeperLoop drains the
// pending_profile_stats_recomputes queue produced by
// derive_event_bundle. It runs ProjectProfilePublicStats and
// ProjectProfileDiscoveryStats out-of-band so the bundle no longer
// pays the per-pubkey advisory-lock + multi-second aggregate cost
// inline.
//
// Multiple sweeper goroutines can run in parallel — claims use FOR
// UPDATE SKIP LOCKED so they never block each other. Each pubkey is
// claimed by exactly one sweeper at a time, so cross-worker conflict
// on the per-pubkey advisory locks is rare.
func RunProfileStatsSweeperLoop(
	ctx context.Context,
	log Logger,
	handlers *derivation.Handlers,
	cfg config.WorkerProfileStatsSweeperConfig,
	workerIdx int,
) {
	if handlers == nil {
		log.Error("profile_stats_sweeper_no_handlers", "worker_idx", workerIdx)
		return
	}
	if !cfg.Enabled || cfg.Interval <= 0 || cfg.BatchSize <= 0 {
		return
	}
	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if workerIdx == 0 {
				reportProfileStatsBacklog(ctx, log, handlers)
			}
			started := time.Now()
			processed, err := handlers.DrainPendingProfileStatsBatch(ctx, cfg.BatchSize)
			outcome := "ok"
			if err != nil {
				outcome = "error"
				log.Error(
					"profile_stats_sweeper_batch_failed",
					"worker_idx", workerIdx,
					"processed", processed,
					"error", err,
				)
			}
			metrics.ObserveProfileStatsSweeperBatch(outcome, processed, time.Since(started))
			// Keep every outstanding obligation in the original queue, with
			// the original mark time and the independent admission guards.
			for err == nil && processed >= cfg.BatchSize {
				timer := time.NewTimer(max(0, profileStatsFullBatchInterval-time.Since(started)))
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				started = time.Now()
				processed, err = handlers.DrainPendingProfileStatsBatch(ctx, cfg.BatchSize)
				outcome = "ok"
				if err != nil {
					outcome = "error"
					log.Error(
						"profile_stats_sweeper_batch_failed",
						"worker_idx", workerIdx,
						"processed", processed,
						"error", err,
					)
				}
				metrics.ObserveProfileStatsSweeperBatch(outcome, processed, time.Since(started))
			}
		}
	}
}
