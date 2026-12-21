package runtime

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/ingestor/relay"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const (
	continuousObservationLifetime = 15 * time.Second
	continuousFrameLimit          = 256 << 10
	continuousWriteTimeout        = 3 * time.Second
	continuousMinimumFree         = bootstrapReserve + 1_000_000_000
	continuousMaxRate             = 20
	continuousMaxWrites           = 4
	continuousMaxDynamicRelays    = 15
	continuousMaxTotalRelays      = 20
)

var errContinuousHold = errors.New("continuous live admission held")

type continuousLease struct {
	Epoch      string    `json:"epoch"`
	MountID    string    `json:"mount_id"`
	PGSystemID string    `json:"postgres_system_id"`
	ObservedAt time.Time `json:"observed_at"`
	Allow      *bool     `json:"allow"`
}

type continuousAdmission struct {
	config    config.IngestorRuntimeConfig
	available func() (uint64, error)
	baseline  []string
	// A single ticker and slot bound attempts and in-flight writes across all
	// relay connections. Waiting holds the connection's current message in place.
	attempts <-chan time.Time
	slot     chan struct{}
	demand   atomic.Int32
}

func openContinuousAdmission(cfg config.IngestorConfig) (*continuousAdmission, func(), error) {
	p := cfg.Runtime
	if p.BootstrapPlan != "" || p.Mode != "live" || cfg.TrustGate.Mode != "trusted_only" ||
		cfg.Backfill.Enabled || cfg.TrustFetch.Enabled ||
		cfg.AuthorMetadataDiscovery.Enabled || cfg.AccountObservation.Enabled ||
		cfg.Shared.MigrateOnBoot || len(cfg.Relay.URLs) == 0 || len(cfg.Relay.URLs) > 7 ||
		!filepath.IsAbs(p.ContinuousAdmission) || !filepath.IsAbs(p.AdmissionMount) ||
		p.DatasetEpoch == "" || p.AdmissionMountID == "" || p.AdmissionPGSystemID == "" || !cfg.Relay.RequireTLS {
		return nil, nil, errors.New("continuous admission requires a pinned epoch, mount and cluster and configured TLS relays with trusted-only live ingestion")
	}
	if p.ContinuousRate < 1 || p.ContinuousRate > continuousMaxRate ||
		p.ContinuousWrites < 1 || p.ContinuousWrites > continuousMaxWrites ||
		p.DynamicRelaySlots < 0 || p.DynamicRelaySlots > continuousMaxDynamicRelays ||
		len(cfg.Relay.URLs)+p.DynamicRelaySlots > continuousMaxTotalRelays ||
		(p.DynamicRelaySlots > 0 && (!cfg.RelayRegistry.Enabled || cfg.RelayRegistry.AllowPrivateNetwork)) {
		return nil, nil, errors.New("continuous admission rate, in-flight writes or dynamic relay slots exceed the reviewed limits")
	}
	for _, url := range cfg.Relay.URLs {
		if !slices.Contains(cfg.Relay.Allowlist, url) || slices.Contains(cfg.Relay.Disabled, url) {
			return nil, nil, errors.New("continuous admission relay is disabled or absent from its allowlist")
		}
	}
	if crawl := cfg.ContactCrawl; crawl.Enabled && (cfg.Shared.LifecyclePin == "" ||
		crawl.BatchSize != 1 || len(crawl.RelayAllowlist) == 0 || !filepath.IsAbs(crawl.PilotFile)) {
		return nil, nil, errors.New("continuous admission permits only a pinned, separately authorized first-import crawler")
	}
	mount := bootstrapPlan{MountPath: p.AdmissionMount, MountID: p.AdmissionMountID}
	ticker := time.NewTicker(time.Second / time.Duration(p.ContinuousRate))
	guard := &continuousAdmission{
		config: p, available: mount.available, baseline: slices.Clone(cfg.Relay.URLs),
		attempts: ticker.C, slot: make(chan struct{}, p.ContinuousWrites),
	}
	return guard, ticker.Stop, nil
}

func (g *continuousAdmission) check(now time.Time) error {
	var lease continuousLease
	if _, err := readBootstrapJSON(g.config.ContinuousAdmission, &lease); err != nil ||
		lease.Allow == nil || !*lease.Allow || lease.Epoch != g.config.DatasetEpoch ||
		lease.MountID != g.config.AdmissionMountID || lease.PGSystemID != g.config.AdmissionPGSystemID ||
		lease.ObservedAt.IsZero() || lease.ObservedAt.After(now) || now.Sub(lease.ObservedAt) >= continuousObservationLifetime {
		return errContinuousHold
	}
	if available, err := g.available(); err != nil || available < continuousMinimumFree {
		return errContinuousHold
	}
	return nil
}

func (g *continuousAdmission) monitor(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	held := g.check(time.Now()) != nil
	metrics.SetContinuousIngestHeld(held)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			next := g.check(time.Now()) != nil
			if held != next {
				metrics.SetContinuousIngestHeld(next)
				slog.Info("ingest_continuous_admission_changed", "held", next)
				held = next
			}
		}
	}
}

func (g *continuousAdmission) await(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.check(time.Now()) == nil {
		return nil
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if g.check(time.Now()) == nil {
				return ctx.Err()
			}
		}
	}
}

func (g *continuousAdmission) wrap(handler relay.MessageHandler) relay.MessageHandler {
	return g.wrapLane(handler, func(url string) string {
		if !slices.Contains(g.baseline, url) {
			return "registry"
		}
		return "configured"
	})
}

func (g *continuousAdmission) wrapLane(handler relay.MessageHandler, laneFor func(string) string) relay.MessageHandler {
	return func(ctx context.Context, url string, payload []byte) error {
		lane := laneFor(url)
		workload := string(readmodel.AdmissionWorkloadFrom(ctx))
		if readmodel.AdmissionWorkload(workload) == readmodel.AdmissionDeferredNote {
			return g.tryDeferred(ctx, handler, lane, url, payload)
		}
		g.demand.Add(1)
		defer g.demand.Add(-1)
		observe := func(phase string, started time.Time) {
			elapsed := time.Since(started)
			metrics.ObserveContinuousIngestPhase(lane, phase, elapsed)
			if workload != "" {
				metrics.ObserveLookupAdmission(workload, phase, elapsed)
			}
		}
		interrupted := func(phase string) {
			if workload != "" {
				metrics.IncLookupAdmission(workload, phase, "interrupted")
			}
		}
		metrics.IncContinuousIngestFrame(lane, "received")
		for {
			started := time.Now()
			err := g.await(ctx)
			observe("lease_wait", started)
			if err != nil {
				interrupted("lease_wait")
				return err
			}
			started = time.Now()
			select {
			case <-ctx.Done():
				observe("slot_wait", started)
				interrupted("slot_wait")
				return ctx.Err()
			case g.slot <- struct{}{}:
			}
			observe("slot_wait", started)
			started = time.Now()
			select {
			case <-ctx.Done():
				<-g.slot
				observe("rate_wait", started)
				interrupted("rate_wait")
				return ctx.Err()
			case <-g.attempts:
			}
			observe("rate_wait", started)
			if ctx.Err() != nil || g.check(time.Now()) != nil {
				<-g.slot
				interrupted("lease_recheck")
				continue
			}
			metrics.IncContinuousIngestFrame(lane, "attempted")
			if slot := relay.EvidenceSlot(ctx); slot != "" {
				metrics.IncIngestRelaySlotAttempt(slot)
			}
			started = time.Now()
			err = g.write(live.WithEvidenceLane(ctx, lane), handler, url, payload)
			observe("processing", started)
			if err != nil {
				metrics.IncContinuousIngestFrame(lane, "failed")
				return err
			}
			metrics.IncContinuousIngestFrame(lane, "handled")
			return nil
		}
	}
}

// Deferred recovery shares the same lease, slot and ticker. It takes only
// immediately available capacity and never makes a live frame wait for a token.
func (g *continuousAdmission) tryDeferred(ctx context.Context, handler relay.MessageHandler, lane, url string, payload []byte) error {
	workload := string(readmodel.AdmissionDeferredNote)
	yield := func(phase string) error {
		metrics.IncLookupAdmission(workload, phase, "shed")
		return readmodel.ErrDeferredAdmissionPressure
	}
	metrics.IncContinuousIngestFrame(lane, "received")
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.demand.Load() != 0 {
		return yield("foreground_or_ingest_pressure")
	}
	started := time.Now()
	leaseErr := g.check(started)
	metrics.ObserveLookupAdmission(workload, "lease_wait", time.Since(started))
	if leaseErr != nil {
		return yield("lease_wait")
	}
	select {
	case g.slot <- struct{}{}:
	default:
		return yield("slot_wait")
	}
	if g.demand.Load() != 0 {
		<-g.slot
		return yield("foreground_or_ingest_pressure")
	}
	select {
	case <-g.attempts:
	default:
		<-g.slot
		return yield("rate_wait")
	}
	if err := ctx.Err(); err != nil {
		<-g.slot
		return err
	}
	if g.check(time.Now()) != nil {
		<-g.slot
		return yield("lease_recheck")
	}
	metrics.IncContinuousIngestFrame(lane, "attempted")
	started = time.Now()
	err := g.write(live.WithEvidenceLane(ctx, lane), handler, url, payload)
	elapsed := time.Since(started)
	metrics.ObserveContinuousIngestPhase(lane, "processing", elapsed)
	metrics.ObserveLookupAdmission(workload, "processing", elapsed)
	if err != nil {
		metrics.IncContinuousIngestFrame(lane, "failed")
		return err
	}
	metrics.IncContinuousIngestFrame(lane, "handled")
	return nil
}

func (g *continuousAdmission) write(ctx context.Context, handler relay.MessageHandler, url string, payload []byte) error {
	defer func() { <-g.slot }()
	write, cancel := context.WithTimeout(ctx, continuousWriteTimeout)
	defer cancel()
	if err := handler(write, url, payload); err != nil {
		return err
	}
	return write.Err()
}
