package runtime

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/ingestor/relay"
)

const (
	continuousObservationLifetime = 15 * time.Second
	continuousFrameLimit          = 256 << 10
	continuousWriteTimeout        = 3 * time.Second
	continuousMinimumFree         = bootstrapReserve + 1_000_000_000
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
	cancel    context.CancelCauseFunc
	// A single ticker and slot bound attempts and in-flight writes across all
	// relay connections. Waiting holds the connection's current message in place.
	attempts <-chan time.Time
	slot     chan struct{}
}

func openContinuousAdmission(ctx context.Context, cfg config.IngestorConfig) (context.Context, *continuousAdmission, func(), error) {
	p := cfg.Runtime
	if p.BootstrapPlan != "" || p.Mode != "live" || cfg.TrustGate.Mode != "trusted_only" ||
		cfg.Backfill.Enabled || cfg.ContactCrawl.Enabled || cfg.TrustFetch.Enabled ||
		cfg.AuthorMetadataDiscovery.Enabled || cfg.AccountObservation.Enabled || cfg.RelayRegistry.Enabled ||
		cfg.Shared.MigrateOnBoot || len(cfg.Relay.URLs) == 0 || len(cfg.Relay.URLs) > 7 ||
		!filepath.IsAbs(p.ContinuousAdmission) || !filepath.IsAbs(p.AdmissionMount) ||
		p.DatasetEpoch == "" || p.AdmissionMountID == "" || p.AdmissionPGSystemID == "" {
		return ctx, nil, nil, errors.New("continuous admission requires a pinned epoch, mount and cluster with static trusted-only live relays")
	}
	for _, url := range cfg.Relay.URLs {
		if !slices.Contains(cfg.Relay.Allowlist, url) || slices.Contains(cfg.Relay.Disabled, url) {
			return ctx, nil, nil, errors.New("continuous admission relay is disabled or absent from its allowlist")
		}
	}
	mount := bootstrapPlan{MountPath: p.AdmissionMount, MountID: p.AdmissionMountID}
	guard := &continuousAdmission{config: p, available: mount.available, slot: make(chan struct{}, 1)}
	if err := guard.check(time.Now()); err != nil {
		return ctx, nil, nil, err
	}
	run, cancel := context.WithCancelCause(ctx)
	ticker := time.NewTicker(200 * time.Millisecond)
	guard.cancel = cancel
	guard.attempts = ticker.C
	return run, guard, func() { ticker.Stop(); cancel(nil) }, nil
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
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := g.check(time.Now()); err != nil {
				g.cancel(err)
				return
			}
		}
	}
}

func (g *continuousAdmission) wrap(handler relay.MessageHandler) relay.MessageHandler {
	return func(ctx context.Context, url string, payload []byte) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case g.slot <- struct{}{}:
		}
		defer func() { <-g.slot }()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-g.attempts:
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := g.check(time.Now()); err != nil {
			g.cancel(err)
			return err
		}
		write, cancel := context.WithTimeout(ctx, continuousWriteTimeout)
		defer cancel()
		err := handler(write, url, payload)
		if err != nil || errors.Is(write.Err(), context.DeadlineExceeded) {
			// Stop all relays before later messages could advance checkpoints
			// past a write with an unknown outcome.
			g.cancel(errContinuousHold)
			return errContinuousHold
		}
		return err
	}
}
