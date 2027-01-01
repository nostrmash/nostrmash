package runtime

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/meili"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/relayintel"
	"github.com/nostrmash/nostrmash/internal/runtimebootstrap"
	"github.com/nostrmash/nostrmash/internal/store"
)

type BuildInfo struct {
	Version string
	Commit  string
	Time    string
}

type Bootstrap struct {
	servingContext         context.Context
	Pool                   *pgxpool.Pool
	Queue                  Queue
	Store                  *store.PostgresStore
	InvalidEventsStore     InvalidEventRetentionStore
	EngagementStore        EngagementRetentionStore
	ReplaceableStore       ReplaceableRetentionStore
	DeletionStore          DeletionRetentionStore
	DeletionLedgerStore    DeletionLedgerRetentionStore
	UntrustedStore         UntrustedRetentionStore
	AuthorRecentStore      AuthorRecentRetentionStore
	SearchDocsStore        SearchDocsRetentionStore
	EventRelaysStore       EventRelaysRetentionStore
	EventTagsStore         EventTagsRetentionStore
	AppliedStatDeltasStore AppliedStatDeltasRetentionStore
	FollowerGainStore      FollowerGainEventsRetentionStore
	TrustRetention         TrustRetentionStore
	ProcessJob             ProcessJobFn
	Handlers               *derivation.Handlers
	WorkerID               string
	MeiliClient            *meili.Client
}

func BootstrapRuntime(ctx context.Context, log Logger, cfg config.WorkerConfig, build BuildInfo) (Bootstrap, func(), error) {
	relayintel.SetProjectionEnabled(cfg.RelayIntel.Enabled && cfg.RelayIntel.ProjectionEnabled)
	pool, err := store.OpenPool(ctx, cfg.Shared.Database.URL, cfg.Shared.Database.MaxConns, "nostrmash-"+cfg.Shared.ServiceName)
	if err != nil {
		log.Error("db_connect", "error", err)
		return Bootstrap{}, func() {}, fmt.Errorf("db connect: %w", err)
	}
	metrics.RegisterDBPool(pool)
	relayintel.LoadSyntheticIdentities(ctx, pool)

	appVersion := runtimebootstrap.ResolveAppVersion()
	version := ResolveBuildVersion(appVersion, build.Version)
	if err := runtimebootstrap.InitTracing(ctx, log, cfg.Shared.ServiceName, "worker", version, cfg.Shared.Environment); err != nil {
		log.Error("tracing_init", "error", err)
		pool.Close()
		return Bootstrap{}, func() {}, fmt.Errorf("tracing init: %w", err)
	}
	runtimebootstrap.RegisterBuildAndDeployment(
		log,
		"worker",
		cfg.Shared.ServiceName,
		cfg.Shared.Environment,
		version,
		build.Commit,
		build.Time,
	)
	ctx, err = store.EnsureServingSchemaReady(ctx, pool, appVersion, cfg.Shared.MigrateOnBoot, cfg.Shared.Lifecycle, cfg.Shared.LifecyclePin)
	if err != nil {
		log.Error("migrate", "error", err)
		runtimebootstrap.ShutdownTracing(log)
		pool.Close()
		return Bootstrap{}, func() {}, fmt.Errorf("migrate: %w", err)
	}
	if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
		log.Error("ensure_registered_derivations", "error", err)
		runtimebootstrap.ShutdownTracing(log)
		pool.Close()
		return Bootstrap{}, func() {}, fmt.Errorf("ensure registered derivations: %w", err)
	}
	log.Info("registered_derivations_ready", "count", len(derivation.RegisteredDerivations))
	derivation.EnableLanguageModelPreload()
	go func() {
		started := time.Now()
		derivation.PreloadLanguageDetectors()
		log.Info("language_detectors_preloaded", "elapsed", time.Since(started).String())
	}()

	queue := jobs.NewQueue(pool)
	postgresStore := store.NewPostgresStore(pool)
	meiliClient, err := meili.NewClient(meili.Config{
		Enabled:      cfg.Meilisearch.Enabled,
		URL:          cfg.Meilisearch.URL,
		MasterKey:    cfg.Meilisearch.MasterKey,
		SearchAPIKey: cfg.Meilisearch.SearchAPIKey,
	})
	if err != nil {
		runtimebootstrap.ShutdownTracing(log)
		pool.Close()
		return Bootstrap{}, func() {}, fmt.Errorf("init meilisearch client: %w", err)
	}
	if meiliClient.Enabled() {
		if err := meiliClient.EnsureIndexesReady(ctx); err != nil {
			// Same Coolify compose race as api: do not fail worker
			// startup because Meilisearch is still binding :7700.
			log.Error("meilisearch_prepare", "error", err)
		}
	}
	incProfile := cfg.IncrementalStats.ProfilePublicStats
	incActivity := cfg.IncrementalStats.AuthorActivityDaily
	incRollups := cfg.IncrementalStats.WindowedRollups
	incDiscovery := cfg.IncrementalStats.ProfileDiscoveryStats
	handlers := derivation.NewHandlersWithOptions(pool, derivation.HandlersOptions{
		MeiliClient:      meiliClient,
		LifecyclePreview: cfg.Shared.Lifecycle,
		SurfaceAuthority: postgresStore,
		// The author-analytics sweeper (spawned below when enabled) reads its
		// window list from the handlers instance; invalid/empty values fall back
		// to the derivation package default.
		AuthorAnalyticsWindows:           cfg.AuthorAnalyticsSweeper.WindowsDays,
		IncrementalProfilePublicStats:    &incProfile,
		IncrementalAuthorActivityDaily:   &incActivity,
		IncrementalWindowedRollups:       &incRollups,
		IncrementalProfileDiscoveryStats: &incDiscovery,
		EngagementWeighting: derivation.EngagementWeightingOptions{
			TrustWeighted:   cfg.DiscoveryEngagement.TrustWeighted,
			UntrustedWeight: cfg.DiscoveryEngagement.UntrustedWeight,
			MaxHops:         cfg.Shared.TrustPolicy.MaxHops,
		},
		// Hot authors otherwise get a full engagement scan on every reaction.
		SweeperRefreshGap: 3 * time.Minute,
	})
	if cfg.DurableReportCustody {
		if err := handlers.EnableDurableReportCustody(ctx); err != nil {
			runtimebootstrap.ShutdownTracing(log)
			pool.Close()
			return Bootstrap{}, func() {}, err
		}
	}
	// Retention purges that hard-delete events (expired engagement,
	// untrusted-author) must reverse whatever incremental author-stat
	// deltas those events previously contributed, or profile_public_stats /
	// author_activity_daily / ... drift upward forever as history ages out.
	// Wired here (rather than at store.NewPostgresStore) because Handlers
	// doesn't exist yet at that point.
	postgresStore.Retention.SetIncrementalStatsReverser(handlers)

	hydrationService, err := buildHydrationService(log, cfg, pool, postgresStore)
	if err != nil {
		log.Error("hydration_service_init", "error", err)
		runtimebootstrap.ShutdownTracing(log)
		pool.Close()
		return Bootstrap{}, func() {}, fmt.Errorf("init hydration service: %w", err)
	}
	historicalMaintenance, err := openHistoricalMaintenance(ctx, pool, cfg.HistoricalMaintenanceURL)
	if err != nil {
		runtimebootstrap.ShutdownTracing(log)
		pool.Close()
		return Bootstrap{}, func() {}, err
	}
	handlers.SetHistoricalMaintenancePool(historicalMaintenance)

	bootstrap := Bootstrap{
		servingContext:         ctx,
		Pool:                   pool,
		Queue:                  queue,
		Store:                  postgresStore,
		InvalidEventsStore:     postgresStore,
		EngagementStore:        postgresStore,
		ReplaceableStore:       postgresStore,
		DeletionStore:          postgresStore,
		DeletionLedgerStore:    postgresStore,
		UntrustedStore:         postgresStore,
		AuthorRecentStore:      postgresStore,
		SearchDocsStore:        postgresStore,
		EventRelaysStore:       postgresStore,
		EventTagsStore:         postgresStore,
		AppliedStatDeltasStore: postgresStore,
		FollowerGainStore:      postgresStore,
		TrustRetention:         postgresStore,
		ProcessJob: func(jobCtx context.Context, job jobs.Job) error {
			if job.JobType == jobs.JobTypeContactCrawlImport {
				return processCrawlWithControl(jobCtx, postgresStore, handlers, job, "/run/nostrmash/continuous")
			}
			if job.JobType == jobs.JobTypeHydrateAccount {
				return processHydrateAccountJob(jobCtx, hydrationService, job)
			}
			return derivation.ProcessJob(jobCtx, handlers, derivation.Job{
				JobType: job.JobType,
				Payload: job.Payload,
			})
		},
		Handlers:    handlers,
		WorkerID:    ResolveWorkerID(),
		MeiliClient: meiliClient,
	}
	shutdown := func() {
		runtimebootstrap.ShutdownTracing(log)
		if historicalMaintenance != nil {
			historicalMaintenance.Close()
		}
		pool.Close()
	}
	return bootstrap, shutdown, nil
}

func openHistoricalMaintenance(ctx context.Context, serving *pgxpool.Pool, databaseURL string) (*pgxpool.Pool, error) {
	var elected bool
	if err := serving.QueryRow(ctx, "SELECT historical_owns_totals()").Scan(&elected); err != nil {
		return nil, fmt.Errorf("read historical writer authority: %w", err)
	}
	if databaseURL == "" {
		if elected {
			return nil, fmt.Errorf("elected historical authority requires a separate maintenance database login")
		}
		return nil, nil
	}
	maintenance, err := store.OpenPool(ctx, databaseURL, 1, "nostrmash-historical-maintenance")
	if err != nil {
		return nil, fmt.Errorf("connect historical maintenance database: %w", err)
	}
	const identity = `concat_ws('|', current_database(), current_schema(), inet_server_addr(), inet_server_port(), pg_postmaster_start_time())`
	var servingStore, servingUser string
	if err := serving.QueryRow(ctx, "SELECT "+identity+", current_user").Scan(&servingStore, &servingUser); err != nil {
		maintenance.Close()
		return nil, fmt.Errorf("identify historical serving database: %w", err)
	}
	var maintenanceStore, maintenanceUser string
	var restricted bool
	if err := maintenance.QueryRow(ctx, `SELECT `+identity+`, current_user,
		(SELECT setting::bigint BETWEEN 0 AND 32768 FROM pg_settings WHERE name='temp_file_limit')
		AND has_function_privilege(current_user,'historical_maintain_generation(bigint,text,text)','EXECUTE')
		AND NOT has_function_privilege(current_user,'historical_open_day(date)','EXECUTE')
		AND NOT has_function_privilege(current_user,'historical_seal_next()','EXECUTE')
		AND NOT has_function_privilege(current_user,'historical_prune_sealed(date,integer)','EXECUTE')
		AND NOT has_table_privilege(current_user,'events','INSERT,UPDATE,DELETE,TRUNCATE')`).Scan(&maintenanceStore, &maintenanceUser, &restricted); err != nil {
		maintenance.Close()
		return nil, fmt.Errorf("verify historical maintenance database permissions: %w", err)
	}
	if !restricted || maintenanceStore != servingStore || maintenanceUser == servingUser {
		maintenance.Close()
		return nil, fmt.Errorf("historical maintenance requires a separate restricted login to the serving database")
	}
	return maintenance, nil
}

// logPoolCapacityBudget reports — and warns when violated — the worker
// process's expected DB-connection demand vs. the configured pgxpool
// MaxConns ceiling. It is a startup diagnostic that surfaced from a
// production incident in which the default pool size of 4 was
// monopolized by sweeper goroutines holding heavy multi-second
// aggregate queries, blocking bundle workers indefinitely at
// pgxpool.Acquire() and producing the symptom of a stalled pipeline
// even though no individual SQL statement was failing.
//
// The demand is the sum of the bundle worker concurrencies and the
// background sweeper concurrencies, plus a small safety reserve for
// ad-hoc queries (metrics reporters, retention loops, registry sync,
// admin endpoints). When demand exceeds capacity by more than the
// reserve, we emit a warning so the operator can either raise
// DATABASE_MAX_CONNS or lower the sweeper concurrencies.
func logPoolCapacityBudget(log Logger, cfg config.WorkerConfig, pool *pgxpool.Pool) {
	if pool == nil {
		return
	}
	bundleDemand := cfg.Concurrency + cfg.LiveConcurrency + cfg.BackfillConcurrency
	sweeperDemand := 0
	if cfg.AuthorAnalyticsSweeper.Enabled {
		sweeperDemand += cfg.AuthorAnalyticsSweeper.Concurrency
	}
	if cfg.ProfileStatsSweeper.Enabled {
		sweeperDemand += cfg.ProfileStatsSweeper.Concurrency
	}
	if cfg.MeilisearchSweeper.Enabled {
		sweeperDemand += cfg.MeilisearchSweeper.Concurrency
	}
	maxConns := int(pool.Config().MaxConns)
	ancillaryReserve := 4
	if maxConns > 0 && bundleDemand+sweeperDemand+ancillaryReserve > maxConns {
		// fitWorkerSweeperConcurrency already shrank the sweepers and
		// kept a single spare connection. Reporting the original reserve
		// of 4 would warn about a budget the process is no longer using.
		ancillaryReserve = 1
	}
	totalDemand := bundleDemand + sweeperDemand + ancillaryReserve
	log.Info(
		"db_pool_capacity_budget",
		"max_conns", maxConns,
		"bundle_demand", bundleDemand,
		"sweeper_demand", sweeperDemand,
		"ancillary_reserve", ancillaryReserve,
		"total_demand", totalDemand,
	)
	if totalDemand > maxConns {
		log.Error(
			"db_pool_capacity_undersized",
			"max_conns", maxConns,
			"total_demand", totalDemand,
			"hint", "raise DATABASE_MAX_CONNS or lower WORKER_AUTHOR_ANALYTICS_SWEEPER_CONCURRENCY / WORKER_PROFILE_STATS_SWEEPER_CONCURRENCY / WORKER_MEILISEARCH_SWEEPER_CONCURRENCY; sweepers run multi-second aggregate queries that monopolize connections and block bundle workers when the pool is undersized",
		)
	}
}

func ResolveBuildVersion(appVersion, buildVersion string) string {
	return runtimebootstrap.ResolveBuildVersion(appVersion, buildVersion)
}

func ResolveWorkerID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown-host"
	}
	host = strings.TrimSpace(host)
	if host == "" {
		host = "unknown-host"
	}
	return fmt.Sprintf("%s:%d", host, os.Getpid())
}
