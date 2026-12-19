package live

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/ingestor/relay"
	"github.com/nostrmash/nostrmash/internal/model"
)

// ResumeSinceResolver computes live subscription since cursors from checkpoints.
type ResumeSinceResolver struct {
	store                    CheckpointStore
	filterGroup              string
	bootstrapLookbackSeconds int64
	overlapSeconds           int64
	nowFn                    func() time.Time
	firstOverlap             *CheckpointTracker
}

func NewResumeSinceResolver(
	store CheckpointStore,
	filterGroup string,
	bootstrapLookbackSeconds int64,
	overlapSeconds int64,
) (*ResumeSinceResolver, error) {
	if store == nil {
		return nil, fmt.Errorf("checkpoint store is required")
	}
	filterGroup = strings.TrimSpace(filterGroup)
	if filterGroup == "" {
		return nil, fmt.Errorf("filter group is required")
	}
	if bootstrapLookbackSeconds <= 0 {
		return nil, fmt.Errorf("bootstrap lookback must be > 0")
	}
	if overlapSeconds < 0 {
		return nil, fmt.Errorf("resume overlap must be >= 0")
	}
	return &ResumeSinceResolver{
		store:                    store,
		filterGroup:              filterGroup,
		bootstrapLookbackSeconds: bootstrapLookbackSeconds,
		overlapSeconds:           overlapSeconds,
		nowFn:                    time.Now,
	}, nil
}

// ReconcileFirstSubscription enables a durable first overlap for a split lane.
func (r *ResumeSinceResolver) ReconcileFirstSubscription(tracker *CheckpointTracker) {
	r.firstOverlap = tracker
}

func (r *ResumeSinceResolver) ResolveSince(
	ctx context.Context,
	relayURL string,
) (relay.SinceResolution, error) {
	checkpoint, err := r.store.GetIngestCheckpoint(ctx, relayURL, model.ModeLive, r.filterGroup)
	if err != nil {
		return relay.SinceResolution{}, fmt.Errorf("load live checkpoint: %w", err)
	}
	now := r.nowFn().UTC().Unix()
	if r.firstOverlap != nil && (checkpoint == nil || checkpoint.EOSESeenAt == nil) {
		since, err := r.firstOverlap.startReconciliation(ctx, relayURL, now, r.bootstrapLookbackSeconds)
		return relay.SinceResolution{
			Since: since, Strategy: "first_overlap_coverage_unknown",
			BootstrapLookbackSeconds: r.bootstrapLookbackSeconds, OverlapSeconds: r.overlapSeconds,
		}, err
	}
	if checkpoint != nil && checkpoint.Since != nil {
		strategy := "checkpoint"
		since := max(0, *checkpoint.Since) - r.overlapSeconds
		if bound := checkpointClockBound(*checkpoint, now); *checkpoint.Since > bound {
			// A historical cursor can be ahead of the actual observation.
			// Start at a bounded distance before the last local progress.
			strategy = "checkpoint_clock_recovery"
			since = max(0, bound) - max(r.bootstrapLookbackSeconds, r.overlapSeconds)
		}
		return relay.SinceResolution{
			Since:                    max(0, since),
			Strategy:                 strategy,
			CheckpointSince:          checkpoint.Since,
			BootstrapLookbackSeconds: r.bootstrapLookbackSeconds,
			OverlapSeconds:           r.overlapSeconds,
		}, nil
	}

	return relay.SinceResolution{
		Since:                    max(0, max(0, now)-r.bootstrapLookbackSeconds),
		Strategy:                 "bootstrap_lookback",
		BootstrapLookbackSeconds: r.bootstrapLookbackSeconds,
		OverlapSeconds:           r.overlapSeconds,
	}, nil
}

func checkpointClockBound(checkpoint model.IngestCheckpoint, now int64) int64 {
	if progress := checkpoint.LastProgressAt; progress != nil && !progress.IsZero() {
		return min(now, progress.Unix())
	}
	return now
}
