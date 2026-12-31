package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/ingestor/relay"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/relayregistry"
	"github.com/nostrmash/nostrmash/internal/relayurl"
	"github.com/nostrmash/nostrmash/internal/replay"
	"github.com/nostrmash/nostrmash/internal/runtimebootstrap"
	"github.com/nostrmash/nostrmash/internal/store"
	storetrust "github.com/nostrmash/nostrmash/internal/store/trust"
	"github.com/nostrmash/nostrmash/internal/watchdog"
)

type BuildInfo struct {
	Version string
	Commit  string
	Time    string
}

// backgroundDrainTimeout bounds how long shutdown waits for background ingest
// loops (relay reconciler/manager, metrics, trust fetch, contact-list crawl,
// discovery) to exit after their context is cancelled, before the caller
// closes the DB pool.
const backgroundDrainTimeout = 15 * time.Second

// guardBackgroundLoop keeps a panic in an optional ingest loop from exiting
// the process. Live relay subscriptions run in sibling goroutines; one bad
// fetch used to take them down with it.
func guardBackgroundLoop(log *slog.Logger, name string, fn func()) {
	defer func() {
		rec := recover()
		if rec == nil {
			return
		}
		if name == "" {
			name = "unknown"
		}
		if log == nil {
			log = slog.Default()
		}
		log.Error(
			"ingestor_background_loop_panic",
			"loop", name,
			"panic", fmt.Sprint(rec),
			"stack", string(debug.Stack()),
		)
		metrics.IncIngestorBackgroundLoopPanic(name)
	}()
	fn()
}

type runner struct {
	eventStore    *store.PostgresStore
	liveAuthority *store.LiveLifecycle
	processor     *live.Processor
	kinds         []int
	trustedSet    *TrustedAuthorSet
	observations  *ObservationBuffer
	admission     *continuousAdmission
}

func Run(ctx context.Context, log *slog.Logger, cfg config.IngestorConfig, build BuildInfo) error {
	if cfg.Replay.ProposalDigest != "" {
		return runProposedLifecycleReplay(ctx, log, cfg)
	}
	if cfg.Shared.EventAdmissionEnabled && (cfg.Shared.ProfileAdmissionSocket == "" || cfg.Runtime.ContinuousAdmission == "") {
		return errors.New("guarded event admission requires the lookup socket and continuous admission")
	}
	if cfg.Runtime.BootstrapPlan != "" && cfg.Runtime.ContinuousAdmission != "" {
		return errors.New("bootstrap and continuous live admission are mutually exclusive")
	}
	if cfg.Runtime.DatasetEpoch != "" && cfg.Runtime.BootstrapPlan == "" && cfg.Runtime.ContinuousAdmission == "" {
		return errors.New("the configured dataset epoch requires an ingestion admission control")
	}
	crawl := cfg.ContactCrawl
	metrics.SetContactListCrawlConfig(crawl.Enabled, crawl.Interval, crawl.BatchSize, crawl.SeedBatch, crawl.MaxHops, crawl.MaxPending, crawl.MaxRelaysPerPubkey)
	var window *bootstrapWindow
	if cfg.Runtime.BootstrapPlan != "" {
		runCtx, bootstrap, release, err := openBootstrapWindow(ctx, cfg, cfg.Runtime.BootstrapPlan, log)
		if err != nil {
			log.Error("ingest_bootstrap_unavailable", "error", err)
			return fmt.Errorf("ingest bootstrap: %w", err)
		}
		defer release()
		ctx, window = runCtx, bootstrap
	}
	var expectedPGSystemID string
	var admission *continuousAdmission
	if cfg.Runtime.ContinuousAdmission != "" {
		guard, release, err := openContinuousAdmission(cfg)
		if err != nil {
			return fmt.Errorf("live admission: %w", err)
		}
		defer release()
		admission = guard
		expectedPGSystemID = cfg.Runtime.AdmissionPGSystemID
	}
	if window != nil {
		expectedPGSystemID = window.plan.PGSystemID
	}
	ctx, pool, shutdown, err := bootstrapRuntime(ctx, log, cfg, build, expectedPGSystemID)
	if err != nil {
		return err
	}
	defer shutdown()

	runner, err := buildRunner(ctx, log, cfg, pool)
	if err != nil {
		return err
	}
	runner.admission = admission
	if window != nil {
		runner.kinds = window.plan.Kinds
		loadCtx, cancel := context.WithTimeout(ctx, bootstrapWriteTimeout)
		err := runner.trustedSet.Refresh(loadCtx, runner.eventStore)
		cancel()
		if err != nil {
			return fmt.Errorf("bootstrap trusted membership: %w", err)
		}
		if runner.trustedSet.Size() == 0 {
			return errors.New("bootstrap requires a published trusted membership before connecting")
		}
	}
	return runLifecycle(ctx, log, cfg, pool, runner, window)
}

func runProposedLifecycleReplay(ctx context.Context, log *slog.Logger, cfg config.IngestorConfig) error {
	if cfg.Runtime.Mode != "replay" || cfg.Shared.MigrateOnBoot || cfg.Backfill.Enabled ||
		cfg.Runtime.BootstrapPlan != "" || cfg.Runtime.ContinuousAdmission != "" || cfg.Runtime.DatasetEpoch != "" ||
		cfg.Shared.ProfileAdmissionSocket != "" || cfg.Shared.EventAdmissionEnabled {
		return errors.New("lifecycle proposal replay requires an already migrated disposable database and offline replay mode")
	}
	// Resolve the durable proposal before normal startup could register
	// derivations, migrate the schema, or start a serving background loop.
	pool, err := store.OpenPool(ctx, cfg.Shared.Database.URL, cfg.Shared.Database.MaxConns, "nostrmash-lifecycle-replay")
	if err != nil {
		return err
	}
	defer pool.Close()
	trial, err := replay.NewProposedLifecycleRunner(ctx, log, pool, cfg.Replay.ProposalDigest)
	if err != nil {
		return fmt.Errorf("open proposal for fixture replay: %w", err)
	}
	_, err = trial.ReplayFixturePath(ctx, cfg.Replay.FixturePath)
	return err
}

func BootstrapRuntime(
	ctx context.Context,
	log *slog.Logger,
	cfg config.IngestorConfig,
	build BuildInfo,
) (*pgxpool.Pool, func(), error) {
	_, pool, shutdown, err := bootstrapRuntime(ctx, log, cfg, build, "")
	return pool, shutdown, err
}

func bootstrapRuntime(ctx context.Context, log *slog.Logger, cfg config.IngestorConfig, build BuildInfo, expectedPGSystemID string) (context.Context, *pgxpool.Pool, func(), error) {
	pool, err := store.OpenPool(ctx, cfg.Shared.Database.URL, cfg.Shared.Database.MaxConns, "nostrmash-"+cfg.Shared.ServiceName)
	if err != nil {
		log.Error("db_connect", "error", err)
		return ctx, nil, func() {}, fmt.Errorf("db connect: %w", err)
	}
	if expectedPGSystemID != "" {
		checkCtx, cancel := context.WithTimeout(ctx, bootstrapWriteTimeout)
		var actual string
		err := pool.QueryRow(checkCtx, "SELECT system_identifier::text FROM pg_control_system()").Scan(&actual)
		cancel()
		if err != nil || actual != expectedPGSystemID {
			pool.Close()
			return ctx, nil, func() {}, errors.New("bootstrap could not verify the connected PostgreSQL cluster identity")
		}
	}
	metrics.RegisterDBPool(pool)

	appVersion := runtimebootstrap.ResolveAppVersion()
	version := ResolveBuildVersion(appVersion, build.Version)
	if err := runtimebootstrap.InitTracing(ctx, log, cfg.Shared.ServiceName, "ingestor", version, cfg.Shared.Environment); err != nil {
		log.Error("tracing_init", "error", err)
		pool.Close()
		return ctx, nil, func() {}, fmt.Errorf("tracing init: %w", err)
	}
	runtimebootstrap.RegisterBuildAndDeployment(
		log,
		"ingestor",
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
		return ctx, nil, func() {}, fmt.Errorf("migrate: %w", err)
	}
	if serving, active := lifecycle.ServingFromContext(ctx); active && serving.Generation != 0 &&
		(cfg.Runtime.Mode != "live" || cfg.Runtime.BootstrapPlan != "" || cfg.Backfill.Enabled ||
			cfg.TrustFetch.Enabled || cfg.AuthorMetadataDiscovery.Enabled) {
		runtimebootstrap.ShutdownTracing(log)
		pool.Close()
		return ctx, nil, func() {}, errors.New("active lifecycle requires live intake without held alternate acquisition lanes")
	}
	if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
		log.Error("ensure_registered_derivations", "error", err)
		runtimebootstrap.ShutdownTracing(log)
		pool.Close()
		return ctx, nil, func() {}, fmt.Errorf("ensure registered derivations: %w", err)
	}
	log.Info("registered_derivations_ready", "count", len(derivation.RegisteredDerivations))
	shutdown := func() {
		runtimebootstrap.ShutdownTracing(log)
		pool.Close()
	}
	return ctx, pool, shutdown, nil
}

func buildRunner(
	ctx context.Context,
	log *slog.Logger,
	cfg config.IngestorConfig,
	pool *pgxpool.Pool,
) (runner, error) {
	kinds, err := ResolveLiveKinds(cfg.Relay)
	if err != nil {
		log.Error("ingestor_filter_group", "error", err)
		return runner{}, err
	}

	eventStore := store.NewPostgresStore(pool)
	liveAuthority, err := eventStore.OpenLiveLifecycle(ctx)
	if err != nil {
		return runner{}, fmt.Errorf("open serving relay authority: %w", err)
	}
	processor, err := live.NewProcessor(log, liveAuthority, nostr.Options{})
	if err != nil {
		log.Error("ingestor_processor", "error", err)
		return runner{}, err
	}
	processor.SetDedupCache(cfg.Runtime.DedupCacheSize)
	processor.SetLifecyclePreview(cfg.Shared.Lifecycle)
	processor.SetDropBridged(cfg.Runtime.DropBridged)

	// Always wire the trust gate. In "open" mode it only records shadow
	// metrics; in "trusted_only" it enforces. Keeping it always wired lets
	// operators watch trusted-set/gate metrics before flipping to enforce.
	trustedSet := NewTrustedAuthorSet(cfg.TrustGate.MaxHops)
	processor.SetTrustGate(cfg.TrustGate.Mode, trustedSet, eventStore)
	processor.SetGiftWrapRecipientLimit(cfg.TrustGate.GiftWrapRecipientPerHour)
	processor.SetRelayInfo(eventStore)
	processor.SetBlockedAuthors(trustedSet)

	var observations *ObservationBuffer
	if cfg.AccountObservation.Enabled {
		observations = NewObservationBuffer(cfg.AccountObservation.MaxBufferKeys)
		processor.SetObservationSink(observations)
	}

	return runner{
		eventStore:    eventStore,
		liveAuthority: liveAuthority,
		processor:     processor,
		kinds:         kinds,
		trustedSet:    trustedSet,
		observations:  observations,
	}, nil
}

func runLifecycle(
	ctx context.Context,
	log *slog.Logger,
	cfg config.IngestorConfig,
	pool *pgxpool.Pool,
	runner runner,
	window *bootstrapWindow,
) error {
	var (
		checkpointTracker *live.CheckpointTracker
		censusTracker     *live.CheckpointTracker
		sinceResolver     relay.SinceResolver
		censusResolver    relay.SinceResolver
		err               error
	)

	// loopCtx governs every background loop so shutdown can cancel and then
	// wait for them to exit before the caller closes the DB pool. waitLoops is
	// deferred (runs before cancelLoops via LIFO) so all return paths drain.
	loopCtx, cancelLoops := context.WithCancel(ctx)
	defer cancelLoops()
	var loopWG sync.WaitGroup
	spawn := func(name string, fn func(context.Context)) {
		loopWG.Add(1)
		go func() {
			defer loopWG.Done()
			guardBackgroundLoop(log, name, func() { fn(loopCtx) })
		}()
	}
	waitLoops := sync.OnceValue(func() bool {
		cancelLoops()
		done := make(chan struct{})
		go func() {
			loopWG.Wait()
			close(done)
		}()
		select {
		case <-done:
			return true
		case <-time.After(backgroundDrainTimeout):
			log.Warn("ingestor_background_loops_drain_timeout", "drain_timeout", backgroundDrainTimeout.String())
			return false
		}
	})
	defer waitLoops()
	if window != nil {
		spawn("bootstrap_resource_monitor", window.monitor)
	}
	if runner.admission != nil {
		spawn("continuous_resource_monitor", runner.admission.monitor)
		if runner.admission.dispatch != nil {
			spawn("continuous_admission_dispatch", runner.admission.dispatch.run)
		}
	}
	if path := cfg.Shared.ProfileAdmissionSocket; path != "" {
		if runner.admission == nil {
			return errors.New("profile lookup admission requires continuous ingestion safeguards")
		}
		listener, release, err := hydration.ListenForProfileAdmission(path)
		if err != nil {
			return fmt.Errorf("start profile lookup admission: %w", err)
		}
		spawn("profile_lookup_admission", func(c context.Context) {
			defer release()
			// Profile and direct event lookup share up to 10% of attempt capacity.
			receiptInterval := 10 * time.Second / time.Duration(cfg.Runtime.ContinuousRate)
			var admitEvent func(context.Context, hydration.EventObservation) error
			if cfg.Shared.EventAdmissionEnabled {
				admitEvent = runner.admitEventObservation
			}
			err := hydration.ServeLookupAdmission(c, listener, receiptInterval, runner.admitProfileObservation, admitEvent, cfg.Runtime.DropBridged)
			if err != nil && c.Err() == nil {
				log.Error("profile_lookup_admission_failed", "error", err)
			}
		})
	}

	runtimebootstrap.StartMetricsEndpoint(ctx, log, cfg.Shared.Observability.MetricsAddr)
	relayHealth := &relayHealthSource{}
	spawn("metrics_logger", func(c context.Context) {
		runMetricsLogger(c, log, runner.processor, 30*time.Second, relayHealth, watchdog.FromEnv())
	})
	spawn("trusted_author_refresh", func(c context.Context) {
		runTrustedAuthorSetRefreshLoop(c, log, runner.trustedSet, runner.eventStore, cfg.TrustGate.Mode, cfg.TrustGate.MaxHops, cfg.TrustGate.RefreshInterval)
	})
	if runner.observations != nil {
		spawn("observation_flush", func(c context.Context) {
			RunObservationFlushLoop(c, log, runner.eventStore, runner.observations, cfg.AccountObservation.FlushInterval)
		})
	}

	if cfg.Runtime.Mode == "replay" {
		replayRunner, replayErr := replay.NewRunner(log, pool, nostr.Options{})
		if replayErr != nil {
			log.Error("replay_runner_init", "error", replayErr)
			return replayErr
		}
		result, replayErr := replayRunner.ReplayFixturePath(ctx, cfg.Replay.FixturePath)
		if replayErr != nil {
			log.Error("replay_failed", "error", replayErr)
			return replayErr
		}
		log.Info(
			"replay_completed",
			"fixture_path", cfg.Replay.FixturePath,
			"entries_replayed", result.EntriesReplayed,
			"jobs_processed", result.JobsProcessed,
			"valid_total", result.IngestCounters.Valid,
			"duplicate_total", result.IngestCounters.Duplicate,
			"invalid_total", result.IngestCounters.Invalid,
		)
		return nil
	}

	checkpointGroup := cfg.Relay.ActiveFilterGroup
	censusKinds := config.CensusKinds()
	primary, census, primaryGroup, censusGroup := runner.liveAuthority.Subscription()
	if primaryGroup != "" {
		if window != nil {
			return errors.New("non-Legacy relay authority is incompatible with reset bootstrap")
		}
		if len(primary) == 0 || slices.ContainsFunc(primary, func(kind int) bool { return !slices.Contains(runner.kinds, kind) }) {
			return errors.New("active lifecycle primary kinds exceed the configured relay filter")
		}
		runner.kinds, censusKinds, checkpointGroup = primary, census, primaryGroup
	}
	if window != nil {
		checkpointGroup = window.plan.checkpointGroup()
	}
	checkpointTracker, err = live.NewCheckpointTracker(
		log,
		runner.liveAuthority,
		checkpointGroup,
		5*time.Second,
	)
	if err != nil {
		log.Error("live_checkpoint_tracker", "error", err)
		return err
	}
	runner.processor.SetCheckpointWriter(checkpointTracker)
	primaryResume, err := live.NewResumeSinceResolver(
		runner.liveAuthority,
		checkpointGroup,
		cfg.Relay.LiveBootstrapLookbackSeconds,
		cfg.Relay.LiveResumeOverlapSeconds,
	)
	if err != nil {
		log.Error("live_since_resolver", "error", err)
		return err
	}
	sinceResolver = primaryResume
	if censusGroup != "" && len(censusKinds) != 0 {
		censusTracker, err = live.NewCheckpointTracker(log, runner.liveAuthority, censusGroup, 5*time.Second)
		if err != nil {
			return err
		}
		censusResume, err := live.NewResumeSinceResolver(runner.liveAuthority, censusGroup,
			cfg.Relay.LiveBootstrapLookbackSeconds, cfg.Relay.LiveResumeOverlapSeconds)
		if err != nil {
			return err
		}
		runner.processor.SetCensusCheckpointWriter(censusTracker)
		checkpointTracker.SetCensusTracker(censusTracker)
		primaryResume.ReconcileFirstSubscription(checkpointTracker)
		censusResume.ReconcileFirstSubscription(censusTracker)
		censusResolver = censusResume
	}
	log.Info(
		"ingestor_live_startup",
		"mode", cfg.Runtime.Mode,
		"filter_group", checkpointGroup,
		"relay_count", len(cfg.Relay.URLs),
		"relay_urls", cfg.Relay.URLs,
		"resume_checkpoint_enabled", true,
		"bootstrap_lookback_seconds", cfg.Relay.LiveBootstrapLookbackSeconds,
		"resume_overlap_seconds", cfg.Relay.LiveResumeOverlapSeconds,
	)
	spawn("checkpoint_freshness", func(c context.Context) {
		runCheckpointFreshnessReporter(c, log, pool, checkpointGroup, 30*time.Second)
	})

	prioritizedRelays := append([]string(nil), cfg.Relay.URLs...)
	if cfg.TrustPrioritization.Enabled {
		prioritizedRelays, err = prioritizeRelaysByTrust(ctx, pool, cfg.Relay.URLs, cfg.TrustPrioritization.TopPubkeys)
		if err != nil {
			log.Warn("trust_relay_prioritization_failed", "error", err)
			prioritizedRelays = append([]string(nil), cfg.Relay.URLs...)
			metrics.IncIngestRelayPriorityDecision("fallback_error")
		} else {
			metrics.IncIngestRelayPriorityDecision("applied")
		}
	} else {
		metrics.IncIngestRelayPriorityDecision("disabled")
		log.Info("trust_relay_prioritization_disabled")
	}

	if cfg.Backfill.Enabled {
		backfillRunner, backfillErr := backfill.NewRunner(
			log,
			backfill.Config{
				Relays:       prioritizedRelays,
				FilterGroup:  cfg.Relay.ActiveFilterGroup,
				Kinds:        runner.kinds,
				Mode:         cfg.Backfill.Mode,
				Since:        cfg.Backfill.Since,
				Until:        cfg.Backfill.Until,
				PageLimit:    cfg.Backfill.PageLimit,
				EmptyPageMax: cfg.Backfill.EmptyPageMax,
			},
			runner.eventStore,
			backfill.WebsocketFetcher{
				Log:            log,
				ConnectTimeout: cfg.Backfill.ConnectTimeout,
				IdleTimeout:    cfg.Backfill.IdleTimeout,
			},
			func(ctx context.Context, relayURL string, payload []byte, page backfill.PageRequest) (*int64, error) {
				return runner.processor.HandleBackfillPageEvent(jobs.WithWorkerPool(ctx, jobs.WorkerPoolBackfill),
					relayURL, payload, page.Kinds, page.Since, page.Until)
			},
		)
		if backfillErr != nil {
			log.Error("backfill_runner_config", "error", backfillErr)
			return backfillErr
		}
		if backfillErr := backfillRunner.Run(ctx); backfillErr != nil {
			log.Error("backfill_runner", "error", backfillErr)
			return backfillErr
		}
		log.Info("backfill_completed", "relay_count", len(prioritizedRelays))
	}

	if cfg.TrustFetch.Enabled {
		spawn("trust_fetch", func(c context.Context) {
			runTrustTargetedFetchLoop(
				c,
				log,
				runner.eventStore,
				cfg.TrustPrioritization,
				cfg.TrustFetch,
				prioritizedRelays,
				authorWriteRelayPolicy{
					disabled:   cfg.Relay.Disabled,
					requireTLS: cfg.Relay.RequireTLS,
				},
				relayregistry.NewStore(pool),
				backfill.WebsocketFetcher{
					Log:            log,
					ConnectTimeout: cfg.Backfill.ConnectTimeout,
					IdleTimeout:    cfg.Backfill.IdleTimeout,
				},
				handlerWithPool(runner.processor.Handle, jobs.WorkerPoolBackfill),
			)
		})
		log.Info(
			"trust_fetch_started",
			"max_tracked_pubkeys", cfg.TrustFetch.MaxTrackedPubkeys,
			"max_selected_per_cycle", cfg.TrustFetch.MaxSelectedPerCycle,
			"refresh_interval", cfg.TrustFetch.RefreshInterval.String(),
		)
	}

	if cfg.ContactCrawl.Enabled {
		binding := runner.liveAuthority.ContactCrawlBinding()
		if runner.admission != nil && binding.Generation == 0 {
			return errors.New("guarded contact-list crawl requires a positive serving generation")
		}
		crawlAdmission := newCrawlRecoveryAdmission(runner.processor, jobs.NewQueue(pool), binding)
		if runner.admission != nil {
			crawlAdmission.checkPressure = runner.admission.check
		}
		spawn("contact_list_crawl", func(c context.Context) {
			runContactListCrawlLoop(
				c,
				log,
				runner.liveAuthority,
				cfg.ContactCrawl,
				prioritizedRelays,
				cfg.Relay.Allowlist,
				cfg.Relay.Disabled,
				cfg.Relay.RequireTLS,
				backfill.WebsocketFetcher{
					Log:            log,
					ConnectTimeout: cfg.Backfill.ConnectTimeout,
					IdleTimeout:    cfg.Backfill.IdleTimeout,
					PublicOnly:     runner.admission != nil,
				},
				crawlAdmission,
			)
		})
		log.Info(
			"contact_list_crawl_configured",
			"batch_size", cfg.ContactCrawl.BatchSize,
			"interval", cfg.ContactCrawl.Interval.String(),
			"max_hops", cfg.ContactCrawl.MaxHops,
		)
	}

	if cfg.AuthorMetadataDiscovery.Enabled {
		spawn("author_metadata_discovery", func(c context.Context) {
			runAuthorMetadataDiscoveryLoop(
				c,
				log,
				runner.eventStore,
				cfg.AuthorMetadataDiscovery,
				prioritizedRelays,
				backfill.WebsocketFetcher{
					Log:            log,
					ConnectTimeout: cfg.Backfill.ConnectTimeout,
					IdleTimeout:    cfg.Backfill.IdleTimeout,
				},
				handlerWithPool(runner.processor.Handle, jobs.WorkerPoolBackfill),
			)
		})
		log.Info(
			"author_metadata_discovery_started",
			"batch_size", cfg.AuthorMetadataDiscovery.BatchSize,
			"interval", cfg.AuthorMetadataDiscovery.Interval.String(),
		)
	}

	if window == nil && (cfg.RelayRegistry.Enabled || runner.admission != nil) {
		handler := handlerWithPool(runner.processor.Handle, jobs.WorkerPoolLive)
		connector := relay.NostrConnector{
			Log: log, Kinds: runner.kinds, CensusKinds: censusKinds,
			FilterGroup: checkpointGroup, SinceResolver: sinceResolver, CensusSinceResolver: censusResolver,
		}
		reconcileCfg := relay.ReconcilerConfig{
			PollInterval: cfg.RelayRegistry.Reconcile.PollInterval,
			DrainTimeout: cfg.RelayRegistry.Reconcile.DrainTimeout,
			FallbackURLs: prioritizedRelays,
			ConnectConfig: relay.Config{
				ConnectTimeout: cfg.Relay.ConnectTimeout, InitialBackoff: cfg.Relay.InitialBackoff,
				MaxBackoff: cfg.Relay.MaxBackoff, LagThreshold: cfg.Relay.LagThreshold,
				DisabledRelays: cfg.Relay.Disabled,
			},
		}
		var provider relay.DesiredSetProvider
		registry := relayregistry.NewStore(pool)
		if runner.admission != nil {
			connector.ReadLimit, connector.PublicOnly, connector.MessageBuffer = continuousFrameLimit, true, 4
			handler = runner.admission.wrap(handler)
			reconcileCfg.Guarded = true
			reconcileCfg.DynamicSlots = cfg.Runtime.DynamicRelaySlots
			reconcileCfg.AwaitDial = runner.admission.await
			if cfg.Runtime.DynamicRelaySlots > 0 {
				provider = relay.DesiredSetFunc(func(ctx context.Context) ([]string, error) {
					return registry.ListGuardedLiveRelays(ctx, checkpointGroup)
				})
			}
		} else {
			provider = registry
		}
		reconciler := relay.NewReconciler(
			log, connector, handler, checkpointTracker, provider, reconcileCfg,
		)
		spawn("relay_reconciler", reconciler.Run)
		relayHealth.Set(reconciler.RelayHealth)
		log.Info("relay_reconciler_started", "baseline_relay_count", len(prioritizedRelays),
			"guarded", reconcileCfg.Guarded, "dynamic_slots", reconcileCfg.DynamicSlots,
			"attempts_per_second", cfg.Runtime.ContinuousRate, "max_writes", cfg.Runtime.ContinuousWrites)
	} else {
		handler := handlerWithPool(runner.processor.Handle, jobs.WorkerPoolLive)
		var readLimit int64
		if window != nil {
			readLimit = 256 << 10
			censusKinds = nil
			handler = window.wrap(handler)
		}
		relayManager, err := relay.NewManager(
			relay.Config{
				Relays:         prioritizedRelays,
				Allowlist:      cfg.Relay.Allowlist,
				DisabledRelays: cfg.Relay.Disabled,
				ConnectTimeout: cfg.Relay.ConnectTimeout,
				InitialBackoff: cfg.Relay.InitialBackoff,
				MaxBackoff:     cfg.Relay.MaxBackoff,
				LagThreshold:   cfg.Relay.LagThreshold,
				StatusSink:     checkpointTracker,
			},
			relay.NostrConnector{
				Log:                 log,
				Kinds:               runner.kinds,
				CensusKinds:         censusKinds,
				ReadLimit:           readLimit,
				FilterGroup:         checkpointGroup,
				SinceResolver:       sinceResolver,
				CensusSinceResolver: censusResolver,
			},
			handler,
			log,
		)
		if err != nil {
			log.Error("relay_config", "error", err)
			return err
		}
		spawn("relay_manager", relayManager.Start)
		relayHealth.Set(func() (int, int) {
			snap := relayManager.Snapshot()
			healthy := 0
			for _, status := range snap {
				if status.State == relay.StateHealthy {
					healthy++
				}
			}
			return healthy, len(snap)
		})
		log.Info("relay_manager_started", "relay_count", len(prioritizedRelays))
	}

	<-ctx.Done()
	if (window != nil || runner.admission != nil) && !waitLoops() {
		return errors.New("ingestion failed to drain before checkpoint reconciliation")
	}
	if checkpointTracker != nil {
		checkpointCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		for _, relayURL := range cfg.Relay.URLs {
			if setErr := checkpointTracker.SetRelayStatus(checkpointCtx, relayURL, relay.StateDisconnected, ""); setErr != nil {
				log.Warn("live_checkpoint_disconnect_shutdown", "relay_url", relayURL, "error", setErr)
				if window != nil {
					return fmt.Errorf("bootstrap checkpoint disconnect: %w", setErr)
				}
			}
		}
		if flushErr := checkpointTracker.FlushAll(checkpointCtx); flushErr != nil {
			log.Warn("live_checkpoint_flush_shutdown", "error", flushErr)
			if window != nil {
				return fmt.Errorf("bootstrap checkpoint flush: %w", flushErr)
			}
		}
	}
	if censusTracker != nil {
		flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		flushErr := censusTracker.FlushAll(flushCtx)
		cancel()
		if flushErr != nil {
			return flushErr
		}
	}

	final := runner.processor.Snapshot()
	log.Info(
		"ingest_metrics_final",
		"valid_total", final.Valid,
		"duplicate_total", final.Duplicate,
		"invalid_total", final.Invalid,
		"gated_total", final.Gated,
	)
	log.Info("shutdown_complete")
	if window != nil {
		return window.result(context.Cause(ctx), final.Valid, final.Duplicate)
	}
	return nil
}

func prioritizeRelaysByTrust(ctx context.Context, pool *pgxpool.Pool, relays []string, topPubkeys int) ([]string, error) {
	if pool == nil || len(relays) == 0 {
		return append([]string(nil), relays...), nil
	}
	eventStore := store.NewPostgresStore(pool)
	sorted, err := eventStore.PrioritizeConfiguredRelaysByTrust(ctx, relays, topPubkeys)
	if err != nil {
		return nil, fmt.Errorf("prioritize relays by trust: %w", err)
	}
	return sorted, nil
}

func SortRelaysByWeights(normalized []string, baseOrder map[string]int, weights map[string]float64) []string {
	return storetrust.SortRelaysByWeights(normalized, baseOrder, weights)
}

func ResolveLiveKinds(cfg config.RelayConfig) ([]int, error) {
	activeGroup := strings.TrimSpace(cfg.ActiveFilterGroup)
	group, ok := cfg.FilterGroups[activeGroup]
	if !ok {
		return nil, fmt.Errorf("active filter group %q is not defined", activeGroup)
	}
	if activeGroup != "default_v1" {
		return nil, fmt.Errorf("filter group %q is configured but not implemented in this chunk", activeGroup)
	}
	return append([]int(nil), group.Kinds...), nil
}

func ResolveBuildVersion(appVersion, buildVersion string) string {
	return runtimebootstrap.ResolveBuildVersion(appVersion, buildVersion)
}

// handlerWithPool wraps a relay event handler so that any derivation jobs
// enqueued while persisting an event are routed to the supplied worker pool.
// This lets live ingest bypass historical backlog by writing into a separate
// queue lane.
func (r runner) admitProfileObservation(ctx context.Context, observation hydration.ProfileObservation) error {
	return r.admitLookupObservation(ctx, observation.Receipt.RelayURL, observation.Receipt.RawJSON,
		func(write context.Context, relayURL string, payload []byte) error {
			return r.processor.HandleProfileObservation(write, relayURL, payload, observation.Receipt.ObservedAt,
				observation.Pubkey, observation.EventID, observation.CreatedAt)
		})
}

func (r runner) admitEventObservation(ctx context.Context, observation hydration.EventObservation) error {
	if !slices.Contains(r.kinds, 1) || !slices.Contains(r.admission.baseline, observation.Receipt.RelayURL) {
		return fmt.Errorf("%w: event lookup admission requires a configured public-note relay", readmodel.ErrInvalidLookupReceipt)
	}
	return r.admitLookupObservation(ctx, observation.Receipt.RelayURL, observation.Receipt.RawJSON,
		func(write context.Context, relayURL string, payload []byte) error {
			return r.processor.HandleEventObservation(write, relayURL, payload, observation.Receipt.ObservedAt,
				observation.EventID, 1)
		})
}

func (r runner) admitLookupObservation(ctx context.Context, relayURL string, raw []byte, handler func(context.Context, string, []byte) error) error {
	url, err := relayurl.Normalize(relayURL, relayurl.NormalizeOptions{RequireTLS: true})
	if err != nil {
		return err
	}
	if err := relayurl.Validate(url, relayurl.ValidateOptions{}); err != nil {
		return err
	}
	handle := handlerWithPool(handler, jobs.WorkerPoolLive)
	admit := r.admission.wrapLane(handle, func(string) string { return "hydration" })
	return admit(ctx, url, raw)
}

func handlerWithPool(
	handler func(ctx context.Context, relayURL string, payload []byte) error,
	workerPool string,
) func(ctx context.Context, relayURL string, payload []byte) error {
	if handler == nil || strings.TrimSpace(workerPool) == "" {
		return handler
	}
	return func(ctx context.Context, relayURL string, payload []byte) error {
		return handler(jobs.WithWorkerPool(ctx, workerPool), relayURL, payload)
	}
}

// runTrustedAuthorSetRefreshLoop periodically reloads the in-memory trusted
// author set from trust_graph_snapshot and publishes set-size/loaded/age
// metrics. It refreshes once immediately so the gate has data shortly after
// startup. On refresh failure the last-good set is retained (see
// TrustedAuthorSet.Refresh) and the age metric keeps growing to surface
// staleness.
func runTrustedAuthorSetRefreshLoop(
	ctx context.Context,
	log *slog.Logger,
	set *TrustedAuthorSet,
	loader trustedAuthorLoader,
	mode string,
	maxHops int,
	every time.Duration,
) {
	if set == nil || loader == nil || every <= 0 {
		return
	}
	log.Info(
		"ingest_trusted_set_refresh_started",
		"mode", mode,
		"max_hops", maxHops,
		"refresh_interval", every.String(),
	)
	refresh := func() {
		if err := set.Refresh(ctx, loader); err != nil {
			log.Warn("ingest_trusted_set_refresh_failed", "error", err)
		}
		metrics.SetIngestTrustedSetLoaded(set.Loaded())
		metrics.SetIngestTrustedSetSize(set.Size())
		if last := set.LastRefreshAt(); !last.IsZero() {
			metrics.SetIngestTrustedSetAge(time.Since(last).Seconds())
		}
	}
	refresh()
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			refresh()
		}
	}
}

type relayHealthSource struct {
	mu sync.RWMutex
	fn func() (healthy, tracked int)
}

func (s *relayHealthSource) Set(fn func() (healthy, tracked int)) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.fn = fn
	s.mu.Unlock()
}

func (s *relayHealthSource) Read() (healthy, tracked int, ok bool) {
	if s == nil {
		return 0, 0, false
	}
	s.mu.RLock()
	fn := s.fn
	s.mu.RUnlock()
	if fn == nil {
		return 0, 0, false
	}
	healthy, tracked = fn()
	return healthy, tracked, true
}

func runMetricsLogger(
	ctx context.Context,
	log *slog.Logger,
	processor *live.Processor,
	every time.Duration,
	health *relayHealthSource,
	emitter *watchdog.Emitter,
) {
	if processor == nil || every <= 0 {
		return
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	processStarted := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			snapshot := processor.Snapshot()
			metrics.SetIngestSnapshot(snapshot.Valid, snapshot.Duplicate, snapshot.Invalid)
			log.Info(
				"ingest_metrics",
				"valid_total", snapshot.Valid,
				"duplicate_total", snapshot.Duplicate,
				"invalid_total", snapshot.Invalid,
				"gated_total", snapshot.Gated,
			)
			if emitter == nil {
				continue
			}
			healthy, tracked, known := health.Read()
			sample, send := watchdog.IngestorSample(watchdog.IngestObservation{
				ProcessStarted: processStarted,
				Valid:          snapshot.Valid,
				Tracked:        tracked,
				Healthy:        healthy,
				HealthKnown:    known,
				ObservedAt:     time.Now(),
			})
			if send {
				emitter.Notify(ctx, sample)
			}
		}
	}
}

func runCheckpointFreshnessReporter(ctx context.Context, log *slog.Logger, pool *pgxpool.Pool, filterGroup string, every time.Duration) {
	if pool == nil || every <= 0 {
		return
	}
	filterGroup = strings.TrimSpace(filterGroup)
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			var latest *time.Time
			err := pool.QueryRow(ctx, `
				SELECT MAX(updated_at)
				FROM ingest_checkpoints
				WHERE mode = 'live' AND filter_group = $1
			`, filterGroup).Scan(&latest)
			if err != nil {
				log.Warn("ingest_checkpoint_freshness_query_failed", "error", err, "filter_group", filterGroup)
				continue
			}
			if latest == nil {
				metrics.SetIngestCheckpointFreshness("live", filterGroup, 1e9)
				continue
			}
			seconds := time.Since(latest.UTC()).Seconds()
			metrics.SetIngestCheckpointFreshness("live", filterGroup, seconds)
		}
	}
}
