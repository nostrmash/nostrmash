package runtime

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"slices"
	"time"

	"github.com/nostrmash/nostrmash/internal/contactlist"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/hydration"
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

type continuousLease = contactlist.Lease

type continuousAdmission struct {
	config    config.IngestorRuntimeConfig
	available func() (uint64, error)
	baseline  []string
	// A single ticker and slot bound attempts and in-flight writes across all
	// relay connections. Waiting holds the connection's current message in place.
	grants <-chan struct{}
	slot   chan struct{}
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
	if crawl := cfg.ContactCrawl; crawl.Enabled {
		if cfg.Shared.LifecyclePin == "" || crawl.BatchSize != 1 || crawl.MaxHops > 2 ||
			crawl.MaxRelaysPerPubkey > 3 || crawl.MaxPending > 100000 ||
			filepath.Clean(crawl.PressureFile) != filepath.Join(p.AdmissionMount, "graph.json") {
			return nil, nil, errors.New("continuous admission requires a pinned crawler using the shared graph authority")
		}
		if len(selectContactCrawlRelays(nil, cfg.Relay.URLs, crawl.RelayAllowlist, cfg.Relay.Disabled, cfg.Relay.RequireTLS, 1)) == 0 {
			return nil, nil, errors.New("continuous contact crawl requires an approved TLS relay shared with ingestion")
		}
	}
	mount := bootstrapPlan{MountPath: p.AdmissionMount, MountID: p.AdmissionMountID}
	ticker := time.NewTicker(time.Second / time.Duration(p.ContinuousRate))
	guard := &continuousAdmission{
		config: p, available: mount.available, baseline: slices.Clone(cfg.Relay.URLs),
		slot: make(chan struct{}, p.ContinuousWrites),
	}
	ctx, cancel := context.WithCancel(context.Background())
	grants := make(chan struct{})
	guard.grants = grants
	go guard.dispatch(ctx, ticker.C, grants)
	return guard, func() { cancel(); ticker.Stop() }, nil
}

// dispatch owns the tick. The unbuffered handoff keeps the current
// payload on its bounded source connection, and canceled receivers leave
// the wait queue immediately. Neither idle nor occupied ticks are banked.
func (g *continuousAdmission) dispatch(ctx context.Context, ticks <-chan time.Time, grants chan<- struct{}) {
	defer close(grants)
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ticks:
			if !ok || ctx.Err() != nil {
				return
			}
		}
		select {
		case g.slot <- struct{}{}:
			select {
			case grants <- struct{}{}:
			default:
				<-g.slot
			}
		default:
		}
	}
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
			if g.check(time.Now()) == nil || ctx.Err() != nil {
				return ctx.Err()
			}
			// The first poll at one second still found a hold. The next
			// would be at least two seconds after the caller sent the receipt.
			// Leave time for the summary's independent visibility recheck.
			if readmodel.AdmissionWorkloadFrom(ctx) == readmodel.AdmissionPrimaryNote && readmodel.FallbackSurfaceFrom(ctx) == readmodel.FallbackNoteSummary {
				return hydration.ErrSummaryLeaseHeld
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
				observe("dispatch_wait", started)
				interrupted("dispatch_wait")
				return ctx.Err()
			case _, open := <-g.grants:
				observe("dispatch_wait", started)
				if !open {
					interrupted("dispatch_wait")
					return context.Canceled
				}
			}
			if g.check(time.Now()) != nil || ctx.Err() != nil {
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

func (g *continuousAdmission) write(ctx context.Context, handler relay.MessageHandler, url string, payload []byte) error {
	defer func() { <-g.slot }()
	write, cancel := context.WithTimeout(ctx, continuousWriteTimeout)
	defer cancel()
	if err := handler(write, url, payload); err != nil {
		return err
	}
	return write.Err()
}
