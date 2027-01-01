package runtime

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/relaycontrol"
	"github.com/nostrmash/nostrmash/internal/relayintel"
	"github.com/nostrmash/nostrmash/internal/relayregistry"
	"github.com/nostrmash/nostrmash/internal/relayvisit"
	"github.com/nostrmash/nostrmash/internal/runtimebootstrap"
)

func Run(ctx context.Context, log Logger, cfg config.WorkerConfig, build BuildInfo, claimLoop ClaimLoopFn) error {
	bootstrap, shutdown, err := BootstrapRuntime(ctx, log, cfg, build)
	if err != nil {
		return err
	}
	defer shutdown()
	RunLifecycle(bootstrap.servingContext, log, cfg, bootstrap, claimLoop)
	return nil
}

func RunLifecycle(ctx context.Context, log Logger, cfg config.WorkerConfig, bootstrap Bootstrap, claimLoop ClaimLoopFn) {
	runtimebootstrap.StartMetricsEndpoint(ctx, log, cfg.Shared.Observability.MetricsAddr)
	runtimebootstrap.StartDebugEndpoint(ctx, log, cfg.Shared.Observability.DebugAddr)
	maxConns := 0
	if bootstrap.Pool != nil {
		maxConns = int(bootstrap.Pool.Config().MaxConns)
	}
	fitted := fitWorkerSweeperConcurrency(cfg, maxConns)
	if fitted.AuthorAnalyticsSweeper.Concurrency != cfg.AuthorAnalyticsSweeper.Concurrency ||
		fitted.ProfileStatsSweeper.Concurrency != cfg.ProfileStatsSweeper.Concurrency ||
		fitted.MeilisearchSweeper.Concurrency != cfg.MeilisearchSweeper.Concurrency {
		log.Info(
			"sweeper_concurrency_capped",
			"max_conns", maxConns,
			"author_analytics", fitted.AuthorAnalyticsSweeper.Concurrency,
			"profile_stats", fitted.ProfileStatsSweeper.Concurrency,
			"meilisearch", fitted.MeilisearchSweeper.Concurrency,
			"author_analytics_requested", cfg.AuthorAnalyticsSweeper.Concurrency,
			"profile_stats_requested", cfg.ProfileStatsSweeper.Concurrency,
			"meilisearch_requested", cfg.MeilisearchSweeper.Concurrency,
		)
	}
	cfg = fitted
	logPoolCapacityBudget(log, cfg, bootstrap.Pool)

	// All background loops (retention, sweepers, metrics, claim loops) share a
	// single cancellable context and WaitGroup so shutdown cancels every loop
	// and waits for them to exit before the caller closes the DB pool.
	loopCtx, cancelLoops := context.WithCancel(ctx)
	defer cancelLoops()
	var wg sync.WaitGroup
	spawn := func(fn func(context.Context)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fn(loopCtx)
		}()
	}

	spawn(func(c context.Context) { RunJobRetentionLoop(c, log, bootstrap.Queue, cfg.JobRetention) })
	spawn(func(c context.Context) {
		RunInvalidEventsRetentionLoop(c, log, bootstrap.InvalidEventsStore, cfg.InvalidEventRetention)
	})
	spawn(func(c context.Context) {
		jobs.RunEngagementRetentionLoop(c, log, bootstrap.EngagementStore, jobs.EngagementRetentionConfig{
			Enabled:          cfg.EngagementRetention.Enabled,
			MaxAge:           cfg.EngagementRetention.MaxAge,
			DeadGrace:        cfg.EngagementRetention.DeadGrace,
			RunInterval:      cfg.EngagementRetention.RunInterval,
			DeleteBatchLimit: cfg.EngagementRetention.DeleteBatchLimit,
		})
	})
	spawn(func(c context.Context) {
		jobs.RunReplaceableRetentionLoop(c, log, bootstrap.ReplaceableStore, jobs.ReplaceableRetentionConfig{
			Enabled:          cfg.ReplaceableRetention.Enabled,
			MinAge:           cfg.ReplaceableRetention.MinAge,
			DeadGrace:        cfg.ReplaceableRetention.DeadGrace,
			RunInterval:      cfg.ReplaceableRetention.RunInterval,
			DeleteBatchLimit: cfg.ReplaceableRetention.DeleteBatchLimit,
			AfterDrain: func(ctx context.Context, age, grace time.Time) {
				if bootstrap.Store == nil {
					return
				}
				result, withheld, err := retireContactAfterDrain(ctx, bootstrap.Store, "/run/nostrmash/continuous", cfg, age, grace)
				if err != nil {
					log.Error("contact_retirement_stopped", "error", err, "reason", withheld, "settled", result.Settled, "observed_wal_bytes", result.WALBytes)
				} else if result.Deleted {
					log.Info("contact_retirement_complete", "settled", result.Settled, "wal_bytes", result.WALBytes)
				} else if withheld != "" && withheld != "retirement_disabled" {
					log.Info("contact_retirement_withheld", "reason", withheld)
				}
			},
		})
	})
	spawn(func(c context.Context) {
		jobs.RunDeletionRetentionLoop(c, log, bootstrap.DeletionStore, jobs.DeletionRetentionConfig{
			Enabled:          cfg.DeletionRetention.Enabled,
			MaxAge:           cfg.DeletionRetention.MaxAge,
			DeadGrace:        cfg.DeletionRetention.DeadGrace,
			RunInterval:      cfg.DeletionRetention.RunInterval,
			DeleteBatchLimit: cfg.DeletionRetention.DeleteBatchLimit,
		})
	})
	spawn(func(c context.Context) {
		jobs.RunDeletionLedgerRetentionLoop(c, log, bootstrap.DeletionLedgerStore, jobs.DeletionLedgerRetentionConfig{
			Enabled:        cfg.DeletionLedgerRetention.Enabled,
			MaxAge:         cfg.DeletionLedgerRetention.MaxAge,
			RunInterval:    cfg.DeletionLedgerRetention.RunInterval,
			ScanBatchLimit: cfg.DeletionLedgerRetention.ScanBatchLimit,
		})
	})
	spawn(func(c context.Context) {
		jobs.RunUntrustedAuthorRetentionLoop(c, log, bootstrap.UntrustedStore, jobs.UntrustedAuthorRetentionConfig{
			Enabled:          cfg.UntrustedAuthorRetention.Enabled,
			MaxAge:           cfg.UntrustedAuthorRetention.MaxAge,
			DeadGrace:        cfg.UntrustedAuthorRetention.DeadGrace,
			RunInterval:      cfg.UntrustedAuthorRetention.RunInterval,
			DeleteBatchLimit: cfg.UntrustedAuthorRetention.DeleteBatchLimit,
		})
	})
	spawn(func(c context.Context) {
		jobs.RunAuthorRecentRetentionLoop(c, log, bootstrap.AuthorRecentStore, jobs.AuthorRecentRetentionConfig{
			Enabled:          cfg.AuthorRecentRetention.Enabled,
			MaxAge:           cfg.AuthorRecentRetention.MaxAge,
			PerAuthorCap:     cfg.AuthorRecentRetention.PerAuthorCap,
			AuthorBatchLimit: cfg.AuthorRecentRetention.AuthorBatchLimit,
			RunInterval:      cfg.AuthorRecentRetention.RunInterval,
			DeleteBatchLimit: cfg.AuthorRecentRetention.DeleteBatchLimit,
		})
	})
	spawn(func(c context.Context) {
		jobs.RunSearchDocsRetentionLoop(c, log, bootstrap.SearchDocsStore, bootstrap.Pool, jobs.SearchDocsRetentionConfig{
			Enabled:      cfg.SearchDocsRetention.Enabled,
			BodyMaxAge:   cfg.SearchDocsRetention.BodyMaxAge,
			BodyMaxChars: cfg.SearchDocsRetention.BodyMaxChars,
			RunInterval:  cfg.SearchDocsRetention.RunInterval,
			BatchLimit:   cfg.SearchDocsRetention.BatchLimit,
		})
	})
	spawn(func(c context.Context) {
		jobs.RunEventRelaysRetentionLoop(c, log, bootstrap.EventRelaysStore, jobs.EventRelaysRetentionConfig{
			Enabled:          cfg.EventRelaysRetention.Enabled,
			MaxAge:           cfg.EventRelaysRetention.MaxAge,
			RunInterval:      cfg.EventRelaysRetention.RunInterval,
			DeleteBatchLimit: cfg.EventRelaysRetention.DeleteBatchLimit,
		})
	})
	spawn(func(c context.Context) {
		jobs.RunEventTagsRetentionLoop(c, log, bootstrap.EventTagsStore, jobs.EventTagsRetentionConfig{
			Enabled:          cfg.EventTagsRetention.Enabled,
			RunInterval:      cfg.EventTagsRetention.RunInterval,
			DeleteBatchLimit: cfg.EventTagsRetention.DeleteBatchLimit,
		})
	})
	spawn(func(c context.Context) {
		jobs.RunAppliedStatDeltasRetentionLoop(c, log, bootstrap.AppliedStatDeltasStore, bootstrap.Pool, jobs.AppliedStatDeltasRetentionConfig{
			Enabled:          cfg.AppliedStatDeltasRetention.Enabled,
			GracePeriod:      cfg.AppliedStatDeltasRetention.GracePeriod,
			RunInterval:      cfg.AppliedStatDeltasRetention.RunInterval,
			DeleteBatchLimit: cfg.AppliedStatDeltasRetention.DeleteBatchLimit,
		})
	})
	spawn(func(c context.Context) {
		jobs.RunFollowerGainEventsRetentionLoop(c, log, bootstrap.FollowerGainStore, jobs.FollowerGainEventsRetentionConfig{
			Enabled:          cfg.FollowerGainRetention.Enabled,
			MaxAge:           cfg.FollowerGainRetention.MaxAge,
			RunInterval:      cfg.FollowerGainRetention.RunInterval,
			DeleteBatchLimit: cfg.FollowerGainRetention.DeleteBatchLimit,
		})
	})
	spawn(func(c context.Context) {
		jobs.RunTrustRetentionHooksLoop(c, log, bootstrap.TrustRetention, bootstrap.Pool, jobs.TrustRetentionHooksLoopConfig{
			DiscoveryCandidates: jobs.TrustRetentionHookScope{
				Enabled:          cfg.TrustRetentionHooks.DiscoveryProjectionCandidates.Enabled,
				TrustedHorizon:   cfg.TrustRetentionHooks.DiscoveryProjectionCandidates.TrustedHorizon,
				UntrustedHorizon: cfg.TrustRetentionHooks.DiscoveryProjectionCandidates.UntrustedHorizon,
			},
			EnrichmentState: jobs.TrustRetentionHookScope{
				Enabled:          cfg.TrustRetentionHooks.LowValueEnrichmentState.Enabled,
				TrustedHorizon:   cfg.TrustRetentionHooks.LowValueEnrichmentState.TrustedHorizon,
				UntrustedHorizon: cfg.TrustRetentionHooks.LowValueEnrichmentState.UntrustedHorizon,
			},
			RunInterval:      cfg.TrustRetentionLoop.RunInterval,
			DeleteBatchLimit: cfg.TrustRetentionLoop.DeleteBatchLimit,
		})
	})
	spawn(func(c context.Context) { jobs.RunRowCountMetricsReporter(c, log, bootstrap.Pool, 60*time.Second) })
	spawn(func(c context.Context) { RunStorageGovernorLoop(c, log, bootstrap.Store, bootstrap.Queue, cfg) })
	spawn(func(c context.Context) { RunAccountStateRecomputeLoop(c, log, bootstrap.Store, cfg.AccountState) })
	spawn(func(c context.Context) { RunMeilisearchStartupSync(c, log, bootstrap.MeiliClient, bootstrap.Pool) })
	spawn(func(c context.Context) { RunRelayWindowSnapshotsLoop(c, log, bootstrap.Handlers) })
	spawn(func(c context.Context) { runAccountStatsSnapshots(c, log, bootstrap.Pool) })
	spawn(func(c context.Context) { RunFeedIndexAndRollupLoop(c, log, bootstrap.Handlers) })
	spawn(func(c context.Context) {
		RunExpiredEventRetentionLoop(c, log, bootstrap.Store, cfg.ExpiredEventRetention)
	})
	spawn(func(c context.Context) {
		RunBridgedEventRetentionLoop(c, log, bootstrap.Store, profileSearchIndex(bootstrap.MeiliClient), cfg.BridgedEventRetention)
	})
	spawn(func(c context.Context) {
		RunNIP05VerificationLoop(c, log, bootstrap.Pool, cfg.NIP05)
	})
	spawn(func(c context.Context) {
		RunLanguageBackfillLoop(c, log, bootstrap.Handlers, bootstrap.MeiliClient, bootstrap.Pool)
	})
	spawn(func(c context.Context) {
		RunIncrementalStatsReconciliationLoop(c, log, bootstrap.Handlers, cfg.IncrementalStats.Reconciliation)
	})

	if cfg.AuthorAnalyticsSweeper.Enabled {
		// The window list (WORKER_AUTHOR_ANALYTICS_WINDOWS_DAYS) was applied to
		// the derivation handlers at construction; every sweeper goroutine reads
		// the same per-instance list. Invalid/empty values fall back to the
		// package default ([7, 30]).
		for i := 0; i < cfg.AuthorAnalyticsSweeper.Concurrency; i++ {
			workerIdx := i
			spawn(func(c context.Context) {
				RunAuthorAnalyticsSweeperLoop(
					c,
					log,
					bootstrap.Handlers,
					cfg.AuthorAnalyticsSweeper,
					workerIdx,
				)
			})
		}
		log.Info(
			"author_analytics_sweeper_enabled",
			"concurrency", cfg.AuthorAnalyticsSweeper.Concurrency,
			"interval", cfg.AuthorAnalyticsSweeper.Interval.String(),
			"batch_size", cfg.AuthorAnalyticsSweeper.BatchSize,
			"windows_days", cfg.AuthorAnalyticsSweeper.WindowsDays,
			"rebuild_timeout", cfg.AuthorAnalyticsSweeper.RebuildTimeout.String(),
		)
	} else {
		log.Info("author_analytics_sweeper_disabled")
	}

	if cfg.ProfileStatsSweeper.Enabled {
		for i := 0; i < cfg.ProfileStatsSweeper.Concurrency; i++ {
			workerIdx := i
			spawn(func(c context.Context) {
				RunProfileStatsSweeperLoop(
					c,
					log,
					bootstrap.Handlers,
					cfg.ProfileStatsSweeper,
					workerIdx,
				)
			})
		}
		log.Info(
			"profile_stats_sweeper_enabled",
			"concurrency", cfg.ProfileStatsSweeper.Concurrency,
			"interval", cfg.ProfileStatsSweeper.Interval.String(),
			"batch_size", cfg.ProfileStatsSweeper.BatchSize,
		)
		// The re-score loop only produces pending-queue rows; it rides the
		// sweeper's enablement because without the sweeper nothing would
		// consume them.
		spawn(func(c context.Context) {
			RunProfileDiscoveryRescoreLoop(c, log, bootstrap.Handlers)
		})
	} else {
		log.Info("profile_stats_sweeper_disabled")
	}

	spawn(func(c context.Context) { runSpamRankRefresh(c, log, bootstrap.Handlers) })

	if cfg.MeilisearchSweeper.Enabled && bootstrap.MeiliClient != nil && bootstrap.MeiliClient.Enabled() {
		for i := 0; i < cfg.MeilisearchSweeper.Concurrency; i++ {
			workerIdx := i
			spawn(func(c context.Context) {
				RunMeilisearchSweeperLoop(
					c,
					log,
					bootstrap.Handlers,
					cfg.MeilisearchSweeper,
					workerIdx,
				)
			})
		}
		log.Info(
			"meilisearch_sweeper_enabled",
			"concurrency", cfg.MeilisearchSweeper.Concurrency,
			"interval", cfg.MeilisearchSweeper.Interval.String(),
			"batch_size", cfg.MeilisearchSweeper.BatchSize,
		)
		// Index retention rides the sweeper enablement: both exist to keep
		// steady-state Meilisearch load bounded, and a deployment that syncs
		// documents also needs the aged ones removed.
		spawn(func(c context.Context) {
			RunMeilisearchIndexRetentionLoop(c, log, bootstrap.MeiliClient, bootstrap.Pool)
		})
	} else {
		log.Info("meilisearch_sweeper_disabled")
	}

	var combinedBaseline relayvisit.ClaimBaseline
	if cfg.RelayRegistry.Enabled {
		slogLogger, ok := any(log).(*slog.Logger)
		if !ok {
			slogLogger = slog.Default()
		}
		registryStore := relayregistry.NewStore(bootstrap.Pool)
		registryController := relaycontrol.NewController(slogLogger, registryStore, bootstrap.Pool, cfg.RelayRegistry)
		if scheduler := registryController.OutboxBaseline(); scheduler != nil {
			combinedBaseline = scheduler.ClaimDueOutboxBaseline
		}
		spawn(registryController.RunRefreshLoop)
	}
	if bootstrap.Pool != nil {
		repairBatch := cfg.RelayIntel.BackfillBatch
		spawn(func(c context.Context) {
			relayintel.RunCanonicalRepair(c, log, bootstrap.Pool, repairBatch)
		})
	}
	if cfg.RelayIntel.Enabled && (cfg.RelayIntel.StatsEnabled || cfg.RelayIntel.BackfillEnabled || cfg.RelayIntel.ActiveProbes) {
		intelCfg := cfg.RelayIntel
		spawn(func(c context.Context) {
			relayintel.RunMaintenance(c, log, bootstrap.Pool, relayintel.MaintenanceConfig{
				StatsEnabled:        intelCfg.StatsEnabled,
				StatsInterval:       intelCfg.StatsInterval,
				BackfillEnabled:     intelCfg.BackfillEnabled,
				BackfillBatch:       intelCfg.BackfillBatch,
				BackfillInterval:    intelCfg.BackfillInterval,
				ActiveProbes:        intelCfg.ActiveProbes,
				ProbeSecretKey:      intelCfg.ProbeSecretKey,
				AllowPrivateNetwork: intelCfg.AllowPrivateNetwork,
				GiftwrapProbes:      intelCfg.GiftwrapProbes,
				ProbeGlobalPerHour:  intelCfg.ProbeGlobalPerHour,
				ProbeMinInterval:    intelCfg.ProbeMinInterval,
				CombinedBaseline:    combinedBaseline,
			})
		})
	}
	const (
		pollInterval = 1 * time.Second
		retryDelay   = 5 * time.Second
	)

	type poolSpec struct {
		name        string
		concurrency int
	}
	specs := []poolSpec{
		{name: jobs.WorkerPoolDefault, concurrency: cfg.Concurrency},
		{name: jobs.WorkerPoolLive, concurrency: cfg.LiveConcurrency},
		{name: jobs.WorkerPoolBackfill, concurrency: cfg.BackfillConcurrency},
	}

	enabledPools := make([]string, 0, len(specs))
	for _, spec := range specs {
		if spec.concurrency <= 0 {
			log.Info("worker_pool_disabled", "worker_pool", spec.name)
			continue
		}
		enabledPools = append(enabledPools, spec.name)
		poolName := spec.name
		spawn(func(c context.Context) { RunStaleRecoveryLoop(c, log, bootstrap.Queue, poolName, cfg.JobRecovery) })
	}
	spawn(func(c context.Context) {
		RunQueueAndRebuildMetricsReporter(c, log, bootstrap.Pool, enabledPools, 30*time.Second)
	})

	log.Info(
		"worker_started",
		"worker_id", bootstrap.WorkerID,
		"claim_batch_size", cfg.ClaimBatchSize,
		"default_concurrency", cfg.Concurrency,
		"live_concurrency", cfg.LiveConcurrency,
		"backfill_concurrency", cfg.BackfillConcurrency,
	)

	for _, spec := range specs {
		if spec.concurrency <= 0 {
			continue
		}
		spec := spec
		spawn(func(c context.Context) {
			claimLoop(
				c,
				log,
				bootstrap.Queue,
				bootstrap.WorkerID,
				spec.name,
				cfg.ClaimBatchSize,
				spec.concurrency,
				pollInterval,
				retryDelay,
				bootstrap.ProcessJob,
			)
		})
	}

	<-ctx.Done()
	cancelLoops()
	waitWithTimeout(&wg, workerDrainTimeout, func() {
		log.Error("worker_background_loops_drain_timeout", "drain_timeout", workerDrainTimeout.String())
	})
	log.Info("shutdown_complete")
}

// workerDrainTimeout bounds how long shutdown waits for background worker loops
// to exit after their context is cancelled, before the caller closes the pool.
const workerDrainTimeout = 30 * time.Second

// waitWithTimeout blocks until wg completes or timeout elapses, invoking onTimeout
// once if the deadline is hit first.
func waitWithTimeout(wg *sync.WaitGroup, timeout time.Duration, onTimeout func()) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		if onTimeout != nil {
			onTimeout()
		}
	}
}
