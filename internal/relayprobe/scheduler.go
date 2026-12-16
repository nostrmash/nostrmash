package relayprobe

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/relayregistry"
	"github.com/nostrmash/nostrmash/internal/relayvisit"
)

// Scheduler runs periodic probe cycles against registry relays.
type Scheduler struct {
	log           *slog.Logger
	registryStore *relayregistry.Store
	prober        *Prober
	cfg           config.RelayRegistryProbingConfig
}

func NewScheduler(
	log *slog.Logger,
	registryStore *relayregistry.Store,
	cfg config.RelayRegistryProbingConfig,
) *Scheduler {
	return &Scheduler{
		log:           log,
		registryStore: registryStore,
		prober: NewProber(ProbeConfig{
			ConnectTimeout: cfg.TimeoutConnect,
			EOSETimeout:    cfg.TimeoutEOSE,
			PublicOnly:     cfg.PublicOnly,
		}),
		cfg: cfg,
	}
}

// RunOnce executes a single probe cycle over eligible relays.
//
// Deadline-sensitive active refresh runs before probation, discovery and
// catalog work. MaxParallel bounds concurrent connections across all pools.
func (s *Scheduler) RunOnce(ctx context.Context) error {
	if !s.cfg.Enabled {
		return nil
	}

	relays, catalogAdded, err := s.candidates(ctx)
	if err != nil {
		return err
	}
	if len(relays) == 0 {
		return nil
	}

	sem := make(chan struct{}, s.cfg.MaxParallel)
	var wg sync.WaitGroup

schedule:
	for _, relay := range relays {
		select {
		case <-ctx.Done():
			break schedule
		case sem <- struct{}{}:
		}

		wg.Add(1)
		go func(rec relayregistry.RelayRecord) {
			defer wg.Done()
			defer func() { <-sem }()

			visit, err := s.claimBaseline(ctx, rec)
			if err != nil {
				s.log.Warn("relay_probe_claim_failed", "relay", rec.NormalizedURL, "error", err)
				return
			}
			if visit != nil {
				visit.complete(ctx, s.prober.Probe(ctx, rec.NormalizedURL))
			}
		}(relay)
	}

	wg.Wait()
	s.log.Info("relay_probe_cycle_completed",
		"selected", len(relays),
		"catalog_added", catalogAdded,
	)
	return nil
}

func (s *Scheduler) candidates(ctx context.Context) ([]relayregistry.RelayRecord, int, error) {
	dueBefore := time.Now().Add(-s.cfg.Interval)
	base, err := s.registryStore.ListRelaysForProbing(ctx, s.cfg.ActivePerCycle, s.cfg.MaxParallel, s.cfg.MaxParallel, dueBefore)
	if err != nil {
		return nil, 0, err
	}
	var catalog []relayregistry.RelayRecord
	if budget := CatalogProbeBudget(s.cfg.CatalogHead, s.cfg.Interval, s.cfg.CatalogFreshness); budget > 0 {
		catalog, err = s.registryStore.ListCatalogProbeTargets(ctx, s.cfg.CatalogHead, budget)
		if err != nil {
			return nil, 0, err
		}
		catalog = slices.DeleteFunc(catalog, func(rec relayregistry.RelayRecord) bool {
			return rec.LastProbeAt != nil && rec.LastProbeAt.After(dueBefore)
		})
	}
	relays := mergeProbeTargets(base, catalog)
	return relays, len(relays) - len(base), nil
}

// ClaimDueOutboxBaseline checks the Registry scheduler's own target set and
// cadence. A Manager worker can claim here only after its ordinary active claim.
func (s *Scheduler) ClaimDueOutboxBaseline(ctx context.Context, key, endpoint string) relayvisit.Baseline {
	// Keep the full configured baseline deadline while leaving ample room in
	// the active claim's 120-second lease for publication and read-back.
	if !s.cfg.Enabled || s.prober.cfg.EOSETimeout > 30*time.Second || registryUsesProxy(endpoint) {
		return nil
	}
	targets, _, err := s.candidates(ctx)
	if err != nil {
		s.log.Warn("relay_probe_combined_selection_failed", "error", err)
		return nil
	}
	for _, rec := range targets {
		if rec.URLKey != key || rec.NormalizedURL != endpoint ||
			(rec.LastProbeAt != nil && time.Since(*rec.LastProbeAt) < s.cfg.Interval) {
			continue
		}
		visit, err := s.claimBaseline(ctx, rec)
		if err != nil {
			s.log.Warn("relay_probe_combined_claim_failed", "relay", endpoint, "error", err)
		}
		if visit != nil {
			return visit
		}
		return nil
	}
	return nil
}

func registryUsesProxy(endpoint string) bool {
	probeURL, err := url.Parse(endpoint)
	if err != nil {
		return true
	}
	// Gorilla applies proxy settings after changing the scheme to HTTP(S).
	if probeURL.Scheme == "wss" {
		probeURL.Scheme = "https"
	} else {
		probeURL.Scheme = "http"
	}
	proxy, err := http.ProxyFromEnvironment(&http.Request{URL: probeURL})
	return err != nil || proxy != nil
}

type baselineVisit struct {
	scheduler *Scheduler
	record    relayregistry.RelayRecord
	token     string
}

func (s *Scheduler) claimBaseline(ctx context.Context, rec relayregistry.RelayRecord) (*baselineVisit, error) {
	token, err := s.registryStore.ClaimBaseline(ctx, rec, s.prober.cfg.ConnectTimeout+s.prober.cfg.EOSETimeout+10*time.Second)
	if err != nil || token == "" {
		return nil, err
	}
	return &baselineVisit{scheduler: s, record: rec, token: token}, nil
}

// CatalogProbeBudget is how many extra catalog-head dials one cycle needs so
// the head is refreshed inside freshness. It is not taken from the live or
// discovery budgets. 80 relays, a 5m interval, and a 60m window is 7 dials.
func CatalogProbeBudget(head int, interval, freshness time.Duration) int {
	if head <= 0 || interval <= 0 || freshness <= 0 {
		return 0
	}
	cycles := int(freshness / interval)
	if cycles < 1 {
		cycles = 1
	}
	n := (head + cycles - 1) / cycles
	if n > head {
		return head
	}
	return n
}

// mergeProbeTargets appends catalog targets whose URL key is not already in
// the base probe list. Base order and length are preserved.
func mergeProbeTargets(base, extra []relayregistry.RelayRecord) []relayregistry.RelayRecord {
	if len(extra) == 0 {
		return base
	}
	seen := make(map[string]struct{}, len(base)+len(extra))
	for _, rec := range base {
		seen[rec.URLKey] = struct{}{}
	}
	out := base
	for _, rec := range extra {
		if _, ok := seen[rec.URLKey]; ok {
			continue
		}
		seen[rec.URLKey] = struct{}{}
		out = append(out, rec)
	}
	return out
}

// RunLoop runs probe cycles at the configured interval.
func (s *Scheduler) RunLoop(ctx context.Context) {
	if !s.cfg.Enabled {
		s.log.Info("relay_probing_disabled")
		return
	}

	if err := s.RunOnce(ctx); err != nil {
		s.log.Error("relay_probe_initial_failed", "error", err)
	}

	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.RunOnce(ctx); err != nil {
				s.log.Error("relay_probe_cycle_failed", "error", err)
			}
		}
	}
}

func (v *baselineVisit) ConnectTimeout() time.Duration {
	return min(5*time.Second, v.scheduler.prober.cfg.ConnectTimeout)
}

func (v *baselineVisit) Check(ctx context.Context, conn *websocket.Conn, elapsed time.Duration) relayvisit.Session {
	baseline := v.scheduler.prober.checkBaseline(ctx, conn, elapsed)
	v.complete(ctx, baseline.Result)
	return baseline.Session
}

func (v *baselineVisit) Release(ctx context.Context) {
	if err := v.scheduler.registryStore.ReleaseBaseline(ctx, v.record.URLKey, v.token); err != nil {
		v.scheduler.log.Warn("relay_probe_claim_release_failed", "relay", v.record.NormalizedURL, "error", err)
	}
}

func (v *baselineVisit) complete(ctx context.Context, result ProbeResult) {
	s, rec := v.scheduler, v.record
	metrics.IncRelayProbeResult(string(result.Status))
	if result.ConnectOK {
		metrics.ObserveRelayProbeLatency("connect", result.ConnectLatencyMs/1000.0)
	}
	if result.EOSEOK {
		metrics.ObserveRelayProbeLatency("eose", result.EOSELatencyMs/1000.0)
	}
	var errCode, errText *string
	if result.ErrorCode != "" {
		errCode = &result.ErrorCode
	}
	if result.ErrorText != "" {
		errText = &result.ErrorText
	}

	var connectLatency, eoseLatency *float64
	if result.ConnectOK {
		connectLatency = &result.ConnectLatencyMs
	}
	if result.EOSEOK {
		eoseLatency = &result.EOSELatencyMs
	}

	obs := relayregistry.ProbeObservation{
		URLKey:           rec.URLKey,
		ProbedAt:         result.ObservedAt,
		ConnectOK:        result.ConnectOK,
		SubscribeOK:      result.SubscribeOK,
		EOSEOK:           result.EOSEOK,
		ConnectLatencyMs: connectLatency,
		EOSELatencyMs:    eoseLatency,
		ErrorCode:        errCode,
		ErrorTextShort:   errText,
	}
	if result.SampleYieldCount > 0 {
		obs.SampleYieldCount = &result.SampleYieldCount
	}

	if _, err := s.registryStore.FinishBaseline(ctx, v.token, obs, result.Status); err != nil {
		s.log.Warn("relay_probe_observation_persist_failed", "relay", rec.NormalizedURL, "error", err)
	}
}
