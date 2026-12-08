package relayintel

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/relayvisit"
)

// Logger is the worker log surface. It has no warning level.
type Logger interface {
	Info(msg string, args ...any)
	Error(msg string, args ...any)
}

// MaintenanceConfig is the worker loop. The secret never leaves this process
// and is not passed to the API.
type MaintenanceConfig struct {
	StatsEnabled        bool
	StatsInterval       time.Duration
	BackfillEnabled     bool
	BackfillBatch       int
	BackfillInterval    time.Duration
	ActiveProbes        bool
	ProbeSecretKey      string
	AllowPrivateNetwork bool
	GiftwrapProbes      bool
	ProbeGlobalPerHour  int
	ProbeMinInterval    time.Duration
	CombinedBaseline    relayvisit.ClaimBaseline
}

const (
	statsRetryInitial = 30 * time.Second
	statsRetryMax     = 5 * time.Minute
)

type statsRefreshSchedule struct {
	next     time.Time
	failures int
}

func (s *statsRefreshSchedule) record(started, finished time.Time, interval time.Duration, err error) {
	switch {
	case err == nil:
		s.failures = 0
		s.next = started.Add(interval)
	case errors.Is(err, ErrStatsFresh):
		s.failures = 0
		delay := statsRetryInitial
		if interval < delay {
			delay = interval
		}
		s.next = finished.Add(delay)
	case errors.Is(err, ErrStatsBusy):
		s.next = finished.Add(statsRetryInitial)
	default:
		s.failures++
		delay := statsRetryMax
		if s.failures <= 4 {
			delay = statsRetryInitial << (s.failures - 1)
		}
		s.next = finished.Add(delay)
	}
}

// RunMaintenance refreshes aggregates, backfills stored events, and optionally
// probes. It returns when ctx is cancelled.
func RunMaintenance(ctx context.Context, log Logger, pool *pgxpool.Pool, cfg MaintenanceConfig) {
	if pool == nil || log == nil {
		return
	}
	log.Info("relay_intel_maintenance_enabled",
		"stats", cfg.StatsEnabled,
		"backfill", cfg.BackfillEnabled,
		"active_probes", cfg.ActiveProbes,
	)
	var probes *probeState
	exclude := ""
	if cfg.ActiveProbes {
		state, pubkey, err := newProbeState(cfg.ProbeSecretKey, cfg.AllowPrivateNetwork, cfg.ProbeGlobalPerHour, cfg.ProbeMinInterval, cfg.GiftwrapProbes)
		if err != nil {
			log.Error("relay_intel_probe_disabled", "error", err.Error())
		} else {
			probes = state
			exclude = pubkey
			RememberSynthetic(pubkey)
			registered := true
			for _, pub := range []string{pubkey, state.recipientPub, state.observerPub} {
				if err := registerSyntheticIdentity(ctx, pool, pub); err != nil {
					log.Error("relay_intel_probe_identity", "error", err.Error())
					registered = false
				}
			}
			if !registered {
				probes = nil
				exclude = ""
				log.Error("relay_intel_probe_disabled", "error", "synthetic identity registry unavailable")
			} else {
				probes.baseline = cfg.CombinedBaseline
				log.Info("relay_intel_probe_identity_ready")
			}
		}
	}
	if cfg.BackfillEnabled {
		if err := ResetProjectionReconcile(ctx, pool); err != nil && !errors.Is(err, ErrNotReady) {
			log.Error("relay_intel_reconcile_reset", "error", err.Error())
		}
	}
	interval := 30 * time.Second
	if cfg.BackfillEnabled && cfg.BackfillInterval > 0 && cfg.BackfillInterval < interval {
		interval = cfg.BackfillInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var stats statsRefreshSchedule
	for {
		now := time.Now()
		if cfg.StatsEnabled && !now.Before(stats.next) {
			err := RefreshStats(ctx, pool, exclude, cfg.StatsInterval)
			if ctx.Err() != nil {
				return
			}
			finished := time.Now()
			stats.record(now, finished, cfg.StatsInterval, err)
			switch {
			case err == nil:
			case errors.Is(err, ErrStatsBusy), errors.Is(err, ErrStatsFresh):
				log.Info("relay_intel_stats_refresh_skipped")
			default:
				metrics.IncWorkerBackgroundLoopError("relay_intel_stats_refresh")
				log.Error("relay_intel_stats_refresh", "error", err.Error(),
					"consecutive_failures", stats.failures,
					"retry_in", stats.next.Sub(finished).String())
				if recErr := RecordStatsFailure(ctx, pool, err); recErr != nil && !errors.Is(recErr, ErrNotReady) {
					log.Error("relay_intel_stats_failure_record", "error", recErr.Error())
				}
			}
		}
		if age, ok, err := StatsAge(ctx, pool, time.Time{}); err == nil && ok {
			metrics.SetRelayIntelStatsAge(age.Seconds())
		}
		if cfg.BackfillEnabled {
			if err := BackfillBatch(ctx, pool, cfg.BackfillBatch); err != nil {
				log.Error("relay_intel_backfill", "error", err.Error())
			}
		}
		if probes != nil {
			if err := probes.Once(ctx, pool); err != nil {
				log.Error("relay_intel_probe", "error", err.Error())
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
