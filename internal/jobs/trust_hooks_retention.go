package jobs

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/maintenance"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

const (
	trustDiscoveryCandidatesTarget = "trusted_discovery_candidates"
	trustAccountStatesTarget       = "account_states_idle"
)

// TrustRetentionStore performs the durable deletes behind the trust retention
// hooks. Satisfied by *store.PostgresStore.
type TrustRetentionStore interface {
	PurgeStaleTrustedDiscoveryCandidates(ctx context.Context, trustedBefore, untrustedBefore time.Time, limit int) (int64, error)
	PurgeIdleAccountStates(ctx context.Context, trustedBefore, untrustedBefore time.Time, limit int) (int64, error)
}

// TrustRetentionHookScope is one trust-aware retention scope: rows classified
// as trusted keep the longer horizon, everything else the shorter one.
type TrustRetentionHookScope struct {
	Enabled          bool
	TrustedHorizon   time.Duration
	UntrustedHorizon time.Duration
}

// TrustRetentionHooksLoopConfig configures the durable trust-retention loop.
// The in-process scopes (discovery cache TTLs, fallback transient metadata)
// are enforced inside internal/query and are not part of this loop.
type TrustRetentionHooksLoopConfig struct {
	DiscoveryCandidates TrustRetentionHookScope
	EnrichmentState     TrustRetentionHookScope
	RunInterval         time.Duration
	DeleteBatchLimit    int
}

func (c TrustRetentionHooksLoopConfig) anyEnabled() bool {
	return c.DiscoveryCandidates.Enabled || c.EnrichmentState.Enabled
}

// RunTrustRetentionHooksLoop periodically applies the durable trust-retention
// hooks: stale trusted discovery candidates and idle low-value account_states
// rows. Blocks until ctx is done.
func RunTrustRetentionHooksLoop(ctx context.Context, log RetentionLogger, store TrustRetentionStore, pool *pgxpool.Pool, cfg TrustRetentionHooksLoopConfig) {
	if !cfg.anyEnabled() {
		log.Info("trust_retention_hooks_disabled")
		return
	}
	if cfg.RunInterval <= 0 || cfg.DeleteBatchLimit <= 0 {
		log.Error(
			"trust_retention_hooks_invalid_config",
			"run_interval", cfg.RunInterval.String(),
			"delete_batch_limit", cfg.DeleteBatchLimit,
		)
		return
	}
	log.Info(
		"trust_retention_hooks_enabled",
		"discovery_candidates_enabled", cfg.DiscoveryCandidates.Enabled,
		"enrichment_state_enabled", cfg.EnrichmentState.Enabled,
		"run_interval", cfg.RunInterval.String(),
		"delete_batch_limit", cfg.DeleteBatchLimit,
	)

	if cfg.DiscoveryCandidates.Enabled {
		metrics.SetRetentionInterval(trustDiscoveryCandidatesTarget, cfg.RunInterval)
	}
	if cfg.EnrichmentState.Enabled {
		metrics.SetRetentionInterval(trustAccountStatesTarget, cfg.RunInterval)
	}
	maintenance.RunScheduled(ctx, pool, log, "trust_retention_hooks", cfg.RunInterval, func(ctx context.Context) error { return runTrustRetentionHooksDrain(ctx, log, store, cfg) })
}

func runTrustRetentionHooksDrain(ctx context.Context, log RetentionLogger, store TrustRetentionStore, cfg TrustRetentionHooksLoopConfig) error {
	var candidatesErr, accountErr error
	if cfg.DiscoveryCandidates.Enabled {
		candidatesErr = drainTrustScope(
			ctx, log, cfg, trustDiscoveryCandidatesTarget, cfg.DiscoveryCandidates,
			store.PurgeStaleTrustedDiscoveryCandidates,
		)
	}
	if cfg.EnrichmentState.Enabled {
		accountErr = drainTrustScope(
			ctx, log, cfg, trustAccountStatesTarget, cfg.EnrichmentState,
			store.PurgeIdleAccountStates,
		)
	}
	return errors.Join(candidatesErr, accountErr)
}

func drainTrustScope(
	ctx context.Context,
	log RetentionLogger,
	cfg TrustRetentionHooksLoopConfig,
	target string,
	scope TrustRetentionHookScope,
	purge func(ctx context.Context, trustedBefore, untrustedBefore time.Time, limit int) (int64, error),
) error {
	drain := retentionDrain{
		log:          log,
		metricTarget: target,
		batchLimit:   cfg.DeleteBatchLimit,
		purgedEvent:  "trust_retention_hooks_purged",
		failedEvent:  "trust_retention_hooks_purge_failed",
		catchupEvent: "trust_retention_hooks_catchup",
		staticFields: []any{"target", target},
		purge: func(ctx context.Context) (int64, []any, error) {
			now := time.Now().UTC()
			trustedBefore := now.Add(-scope.TrustedHorizon)
			untrustedBefore := now.Add(-scope.UntrustedHorizon)
			deleted, err := purge(ctx, trustedBefore, untrustedBefore, cfg.DeleteBatchLimit)
			if err != nil {
				return 0, nil, err
			}
			return deleted, []any{
				"trusted_before", trustedBefore.Format(time.RFC3339),
				"untrusted_before", untrustedBefore.Format(time.RFC3339),
			}, nil
		},
	}
	return drain.runCycle(ctx)
}
