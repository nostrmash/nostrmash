package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/ingestor/relay"
	"golang.org/x/sys/unix"
)

const (
	bootstrapReserve             = 100_000_000_000
	bootstrapObservationLifetime = 15 * time.Second
	bootstrapWriteTimeout        = 3 * time.Second
)

var (
	bootstrapTicketID        = regexp.MustCompile(`^[0-9a-f]{32}$`)
	errBootstrapAttemptsDone = errors.New("bootstrap attempt budget reached")
)

type bootstrapPlan struct {
	TicketID           string `json:"ticket_id"`
	digest             string
	Epoch              string    `json:"epoch"`
	Relay              string    `json:"relay"`
	Kinds              []int     `json:"kinds"`
	StartsAt           time.Time `json:"starts_at"`
	ExpiresAt          time.Time `json:"expires_at"`
	MaxAttempts        int       `json:"max_attempts"`
	MinAccepted        int       `json:"min_accepted"`
	MinAcceptedPercent int       `json:"min_accepted_percent"`
	DrainDiskBytes     uint64    `json:"drain_disk_bytes"`
	PGSystemID         string    `json:"postgres_system_id"`
	WALBaseline        uint64    `json:"wal_baseline_bytes"`
	MaxWALBytes        uint64    `json:"max_wal_bytes"`
	DrainWALBytes      uint64    `json:"drain_wal_bytes"`
	MountPath          string    `json:"mount_path"`
	MountID            string    `json:"mount_id"`
	MaxDiskBytes       uint64    `json:"max_disk_bytes"`
	MinAvailable       uint64    `json:"min_available_bytes"`
	Observation        string    `json:"observation_path"`
	StateDirectory     string    `json:"state_directory"`
}

func readBootstrapJSON(path string, value any) ([]byte, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 4096 {
		return nil, errors.New("invalid bootstrap file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil {
		return nil, err
	}
	if len(raw) > 4096 {
		return nil, errors.New("invalid bootstrap file")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, errors.New("unexpected bootstrap file contents")
	}
	return raw, nil
}

func (p bootstrapPlan) validate(cfg config.IngestorConfig, now time.Time) error {
	if cfg.Runtime.Mode != "live" || len(cfg.Relay.URLs) != 1 || cfg.Relay.URLs[0] != p.Relay ||
		cfg.Relay.LiveBootstrapLookbackSeconds > 300 || cfg.TrustGate.Mode != "trusted_only" ||
		slices.Contains(cfg.Relay.Disabled, p.Relay) ||
		cfg.Backfill.Enabled || cfg.RelayRegistry.Enabled || cfg.TrustFetch.Enabled ||
		cfg.TrustPrioritization.Enabled || cfg.ContactCrawl.Enabled ||
		cfg.AuthorMetadataDiscovery.Enabled || cfg.AccountObservation.Enabled || cfg.Shared.MigrateOnBoot {
		return errors.New("bootstrap requires only the selected relay and a prepared schema")
	}
	if !bootstrapTicketID.MatchString(p.TicketID) || p.Epoch == "" || p.PGSystemID == "" ||
		p.WALBaseline == 0 || p.MaxWALBytes == 0 || p.MaxWALBytes > 1_000_000_000 ||
		p.DrainWALBytes == 0 || p.DrainWALBytes >= p.MaxWALBytes ||
		p.DrainDiskBytes == 0 || p.DrainDiskBytes >= p.MaxDiskBytes ||
		p.MinAccepted < 1 || p.MinAccepted > p.MaxAttempts ||
		p.MinAcceptedPercent < 1 || p.MinAcceptedPercent > 100 || p.MountID == "" || !filepath.IsAbs(p.MountPath) || !filepath.IsAbs(p.Observation) ||
		!filepath.IsAbs(p.StateDirectory) ||
		p.MaxAttempts < 1 || p.MaxAttempts > 10000 || p.StartsAt.IsZero() || p.StartsAt.After(now) ||
		!p.ExpiresAt.After(now) || p.ExpiresAt.Sub(p.StartsAt) > 15*time.Minute ||
		p.MaxDiskBytes == 0 || p.MaxDiskBytes > 1_000_000_000 || p.MinAvailable < bootstrapReserve {
		return errors.New("invalid bounded bootstrap plan")
	}
	configured, err := ResolveLiveKinds(cfg.Relay)
	if err != nil {
		return err
	}
	if len(p.Kinds) == 0 || !slices.IsSorted(p.Kinds) || len(slices.Compact(slices.Clone(p.Kinds))) != len(p.Kinds) {
		return errors.New("bootstrap requires unique sorted event kinds")
	}
	for _, kind := range p.Kinds {
		if !slices.Contains(configured, kind) || config.IsCensusKind(kind) {
			return errors.New("bootstrap event kind is outside the configured live filter")
		}
	}
	return nil
}

// Keep bounded admissions out of the regular relay checkpoint, and share
// progress across tickets only when the relay, epoch and filter are identical.
func (p bootstrapPlan) checkpointGroup() string {
	digest := sha256.Sum256(fmt.Appendf(nil, "%q:%q:%v", p.Epoch, p.Relay, p.Kinds))
	return "bootstrap-" + hex.EncodeToString(digest[:16])
}

func (p bootstrapPlan) available() (uint64, error) {
	file, err := os.Open(p.MountPath)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	fd := int(file.Fd())
	var mount unix.Stat_t
	if err := unix.Fstat(fd, &mount); err != nil {
		return 0, err
	}
	device := uint64(mount.Dev) //nolint:unconvert // Darwin's Stat_t.Dev is int32.
	if fmt.Sprintf("%d:%d", unix.Major(device), unix.Minor(device)) != p.MountID {
		return 0, errors.New("bootstrap filesystem identity changed")
	}
	var fs unix.Statfs_t
	if err := unix.Fstatfs(fd, &fs); err != nil {
		return 0, err
	}
	return fs.Bavail * uint64(fs.Bsize), nil
}

func (p bootstrapPlan) checkObservation(now time.Time) error {
	// Pointers on input fields distinguish zero from unavailable telemetry.
	var wire struct {
		Epoch         string    `json:"epoch"`
		TicketID      string    `json:"ticket_id"`
		TicketDigest  string    `json:"ticket_sha256"`
		PGSystemID    string    `json:"postgres_system_id"`
		CumulativeWAL *uint64   `json:"cumulative_wal_bytes"`
		ObservedAt    time.Time `json:"observed_at"`
		RetainedWAL   *uint64   `json:"retained_wal_bytes"`
		VisibleTemp   *uint64   `json:"visible_temp_bytes"`
		WALRate       *uint64   `json:"wal_bytes_per_second"`
		Hold          *bool     `json:"hold"`
	}
	if _, err := readBootstrapJSON(p.Observation, &wire); err != nil {
		return errors.New("bootstrap observation unavailable")
	}
	if wire.Epoch != p.Epoch || wire.TicketID != p.TicketID || wire.TicketDigest != p.digest ||
		wire.PGSystemID != p.PGSystemID || wire.CumulativeWAL == nil || wire.ObservedAt.Before(p.StartsAt) || wire.ObservedAt.After(now) ||
		now.Sub(wire.ObservedAt) > bootstrapObservationLifetime || wire.RetainedWAL == nil ||
		wire.VisibleTemp == nil || wire.WALRate == nil || wire.Hold == nil {
		return errors.New("bootstrap observation stale or incomplete")
	}
	if *wire.Hold || *wire.CumulativeWAL >= p.MaxWALBytes-p.DrainWALBytes || *wire.RetainedWAL >= 8_000_000_000 || *wire.VisibleTemp >= 1<<30 || *wire.WALRate >= 27_000_000 {
		return errors.New("bootstrap resource budget exhausted")
	}
	return nil
}

// A persistent directory is shared by all bootstrap runs for this dataset.
// A restart may consume a new, explicitly allocated plan; it cannot re-spend
// the previous plan, even when its in-flight admission outcome is unknown.
func claimBootstrapPlan(dirPath, ticketID string) (func(), error) {
	if !bootstrapTicketID.MatchString(ticketID) {
		return nil, errors.New("invalid bootstrap ticket ID")
	}
	dir, err := os.Open(dirPath)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		dir.Close()
		return nil, fmt.Errorf("bootstrap already active or lock unavailable: %w", err)
	}
	marker, err := os.OpenFile(filepath.Join(dirPath, ticketID+".started"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		dir.Close()
		return nil, fmt.Errorf("claim bootstrap plan once: %w", err)
	}
	if err := marker.Close(); err != nil {
		_ = dir.Close()
		return nil, err
	}
	if err := dir.Sync(); err != nil {
		dir.Close()
		return nil, fmt.Errorf("persist bootstrap plan claim: %w", err)
	}
	return func() { dir.Close() }, nil
}

type bootstrapWindow struct {
	plan      bootstrapPlan
	floor     uint64
	attempts  int
	cancel    context.CancelCauseFunc
	log       *slog.Logger
	available func() (uint64, error)
}

func openBootstrapWindow(ctx context.Context, cfg config.IngestorConfig, path string, log *slog.Logger) (context.Context, *bootstrapWindow, func(), error) {
	fail := func(err error) (context.Context, *bootstrapWindow, func(), error) { return ctx, nil, nil, err }
	var plan bootstrapPlan
	if !filepath.IsAbs(path) {
		return fail(errors.New("bootstrap plan path must be absolute"))
	}
	raw, err := readBootstrapJSON(path, &plan)
	if err != nil {
		return fail(fmt.Errorf("load bootstrap plan: %w", err))
	}
	digest := sha256.Sum256(raw)
	plan.digest = hex.EncodeToString(digest[:])
	control := filepath.Dir(path)
	if filepath.Clean(plan.StateDirectory) == control || filepath.Dir(plan.Observation) != control {
		return fail(errors.New("bootstrap requires separate control and marker directories"))
	}
	now := time.Now()
	if err := plan.validate(cfg, now); err != nil {
		return fail(err)
	}
	available, err := plan.available()
	if err != nil {
		return fail(err)
	}
	if available < plan.MinAvailable || available-plan.MinAvailable < plan.MaxDiskBytes {
		return fail(errors.New("bootstrap cannot reserve its full disk budget"))
	}
	if err := plan.checkObservation(now); err != nil {
		return fail(err)
	}
	release, err := claimBootstrapPlan(plan.StateDirectory, plan.TicketID)
	if err != nil {
		return fail(err)
	}
	deadline, end := context.WithDeadline(ctx, plan.ExpiresAt)
	runCtx, cancel := context.WithCancelCause(deadline)
	window := &bootstrapWindow{plan: plan, floor: available - plan.MaxDiskBytes + plan.DrainDiskBytes, cancel: cancel, log: log, available: plan.available}
	return runCtx, window, func() { end(); release() }, nil
}

func (w *bootstrapWindow) check() error {
	available, err := w.available()
	if err != nil || available <= w.floor {
		return errors.New("bootstrap filesystem budget exhausted or unavailable")
	}
	return w.plan.checkObservation(time.Now())
}

func (w *bootstrapWindow) monitor(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.check(); err != nil {
				w.cancel(err)
				return
			}
		}
	}
}

// The single relay manager calls this synchronously. Spend a slot before any
// handler write. Duplicate, invalid, and rejected messages spend slots too.
func (w *bootstrapWindow) wrap(handler relay.MessageHandler) relay.MessageHandler {
	return func(ctx context.Context, relayURL string, payload []byte) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := w.check(); err != nil {
			w.cancel(err)
			return err
		}
		w.attempts++
		if w.attempts >= w.plan.MaxAttempts {
			defer w.cancel(errBootstrapAttemptsDone)
		}
		var event struct {
			Kind *int `json:"kind"`
		}
		if err := json.Unmarshal(payload, &event); err != nil || event.Kind == nil || !slices.Contains(w.plan.Kinds, *event.Kind) {
			return errors.New("event is outside the bootstrap filter")
		}
		writeCtx, cancel := context.WithTimeout(ctx, bootstrapWriteTimeout)
		defer cancel()
		err := handler(writeCtx, relayURL, payload)
		if err != nil {
			w.cancel(fmt.Errorf("bootstrap handler: %w", err))
		}
		return err
	}
}

func (w *bootstrapWindow) result(cause error, accepted, duplicates uint64) error {
	w.log.Info("ingest_bootstrap_outcome", "ticket_id", w.plan.TicketID,
		"attempts", w.attempts, "canonical_inserts", accepted, "duplicates", duplicates, "cause", cause)
	if cause != errBootstrapAttemptsDone && cause != context.DeadlineExceeded {
		return fmt.Errorf("bootstrap interrupted: %w", cause)
	}
	if accepted < uint64(w.plan.MinAccepted) || accepted*100 < uint64(w.attempts*w.plan.MinAcceptedPercent) {
		return errors.New("bootstrap failed to meet the approved canonical admission minimum")
	}
	return nil
}
