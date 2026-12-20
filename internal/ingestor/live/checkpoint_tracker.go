package live

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/ingestor/relay"
	"github.com/nostrmash/nostrmash/internal/model"
)

// CheckpointStore persists per-relay checkpoint state.
type CheckpointStore interface {
	GetIngestCheckpoint(
		ctx context.Context,
		relayURL string,
		mode string,
		filterGroup string,
	) (*model.IngestCheckpoint, error)
	UpsertIngestCheckpoint(ctx context.Context, checkpoint model.IngestCheckpoint) error
}

// CheckpointTracker batches live checkpoint progress and mirrors relay status changes.
type CheckpointTracker struct {
	log         *slog.Logger
	store       CheckpointStore
	filterGroup string
	flushEvery  time.Duration
	nowFn       func() time.Time
	census      *CheckpointTracker

	mu      sync.Mutex
	byRelay map[string]*relayCheckpointState
}

type relayCheckpointState struct {
	checkpoint model.IngestCheckpoint
	lastFlush  time.Time
	dirty      bool
}

func NewCheckpointTracker(
	log *slog.Logger,
	store CheckpointStore,
	filterGroup string,
	flushEvery time.Duration,
) (*CheckpointTracker, error) {
	if store == nil {
		return nil, fmt.Errorf("checkpoint store is required")
	}
	filterGroup = strings.TrimSpace(filterGroup)
	if filterGroup == "" {
		return nil, fmt.Errorf("filter group is required")
	}
	if flushEvery <= 0 {
		flushEvery = 5 * time.Second
	}
	if log == nil {
		log = slog.Default()
	}
	return &CheckpointTracker{
		log:         log,
		store:       store,
		filterGroup: filterGroup,
		flushEvery:  flushEvery,
		nowFn:       time.Now,
		byRelay:     make(map[string]*relayCheckpointState),
	}, nil
}

// SetCensusTracker routes the census receipt to its own checkpoint.
func (t *CheckpointTracker) SetCensusTracker(census *CheckpointTracker) { t.census = census }

// startReconciliation persists the requested lower bound before the first
// split-lane subscription. A disconnect before EOSE may leave an event cursor
// ahead of undelivered stored frames, whose order is controlled by the relay.
func (t *CheckpointTracker) startReconciliation(ctx context.Context, url string, now, lookback int64) (int64, error) {
	const prefix = "first_live_overlap:"
	since := max(0, now-lookback)
	t.mu.Lock()
	state := t.ensureRelayStateLocked(url)
	if cursor := state.checkpoint.Cursor; cursor != nil {
		if previous, err := strconv.ParseInt(strings.TrimPrefix(*cursor, prefix), 10, 64); strings.HasPrefix(*cursor, prefix) && err == nil {
			// Retain the initial bound through a retry, with at most one
			// additional lookback window of replay after a prolonged outage.
			since = max(0, max(now-2*lookback, min(since, previous)))
		}
	}
	cursor := prefix + strconv.FormatInt(since, 10)
	state.checkpoint.Cursor = &cursor
	state.checkpoint.UpdatedAt = t.nowFn().UTC()
	state.dirty = true
	t.mu.Unlock()
	return since, t.FlushRelay(ctx, url)
}

func (t *CheckpointTracker) MarkEventProcessed(
	ctx context.Context,
	relayURL string,
	eventID string,
	createdAt int64,
) error {
	relayURL = strings.TrimSpace(relayURL)
	if relayURL == "" {
		return fmt.Errorf("relay url is required")
	}
	eventID = strings.TrimSpace(eventID)
	if createdAt < 0 {
		createdAt = 0
	}
	now := t.nowFn().UTC()

	t.mu.Lock()
	state := t.ensureRelayStateLocked(relayURL)
	if since := state.checkpoint.Since; since != nil && *since > checkpointClockBound(state.checkpoint, now.Unix()) {
		state.checkpoint.Since = nil
	}
	if createdAt <= now.Unix() && (state.checkpoint.Since == nil || createdAt > *state.checkpoint.Since) {
		state.checkpoint.Since = ptrInt64(createdAt)
	}
	if eventID != "" {
		state.checkpoint.LastEventID = ptrString(eventID)
	}
	state.checkpoint.LastProgressAt = ptrTime(now)
	state.checkpoint.Status = model.CheckpointHealthy
	state.checkpoint.LastError = nil
	state.checkpoint.UpdatedAt = now
	state.dirty = true
	shouldFlush := state.lastFlush.IsZero() || now.Sub(state.lastFlush) >= t.flushEvery
	t.mu.Unlock()

	if !shouldFlush {
		return nil
	}
	return t.FlushRelay(ctx, relayURL)
}

func (t *CheckpointTracker) SetRelayStatus(
	ctx context.Context,
	relayURL string,
	state relay.State,
	lastError string,
) error {
	relayURL = strings.TrimSpace(relayURL)
	if relayURL == "" {
		return fmt.Errorf("relay url is required")
	}
	now := t.nowFn().UTC()

	t.mu.Lock()
	checkpointState := t.ensureRelayStateLocked(relayURL)
	prevStatus := checkpointState.checkpoint.Status
	checkpointState.checkpoint.Status = normalizeRelayState(state)
	if state == relay.StateConnecting {
		checkpointState.checkpoint.ReconnectCount++
	}
	if state == relay.StateHealthy {
		checkpointState.checkpoint.LastConnectedAt = ptrTime(now)
	}
	if becameDisconnected(prevStatus, checkpointState.checkpoint.Status) || state == relay.StateDisconnected {
		checkpointState.checkpoint.LastDisconnectedAt = ptrTime(now)
	}
	lastError = strings.TrimSpace(lastError)
	if lastError == "" {
		checkpointState.checkpoint.LastError = nil
		checkpointState.checkpoint.LastErrorAt = nil
	} else {
		checkpointState.checkpoint.LastError = ptrString(lastError)
		checkpointState.checkpoint.LastErrorAt = ptrTime(now)
	}
	checkpointState.checkpoint.UpdatedAt = now
	checkpointState.dirty = true
	t.mu.Unlock()

	return t.FlushRelay(ctx, relayURL)
}

// RecordStoredEvents records a live relay's acknowledgement after the earlier
// frames on that connection have reached the ingestion handler.
func (t *CheckpointTracker) RecordStoredEvents(ctx context.Context, relayURL string, boundary relay.StoredEventsBoundary) error {
	relayURL = strings.TrimSpace(relayURL)
	if relayURL == "" {
		return fmt.Errorf("relay url is required")
	}
	if boundary.Census {
		if t.census == nil {
			return nil
		}
		boundary.Census = false
		return t.census.RecordStoredEvents(ctx, relayURL, boundary)
	}
	if !boundary.Valid() {
		return fmt.Errorf("invalid stored events boundary")
	}
	t.mu.Lock()
	state := t.ensureRelayStateLocked(relayURL)
	if state.checkpoint.EOSESeenAt == nil || state.checkpoint.EOSESeenAt.Before(boundary.SeenAt) {
		state.checkpoint.EOSESeenAt = ptrTime(boundary.SeenAt.UTC())
		state.checkpoint.EOSESince = ptrInt64(boundary.Since)
		state.checkpoint.Cursor = nil
		state.checkpoint.UpdatedAt = t.nowFn().UTC()
		state.dirty = true
	}
	t.mu.Unlock()
	return t.FlushRelay(ctx, relayURL)
}

func (t *CheckpointTracker) FlushRelay(ctx context.Context, relayURL string) error {
	relayURL = strings.TrimSpace(relayURL)
	if relayURL == "" {
		return fmt.Errorf("relay url is required")
	}

	t.mu.Lock()
	state := t.ensureRelayStateLocked(relayURL)
	if !state.dirty {
		t.mu.Unlock()
		return nil
	}
	snapshot := state.checkpoint
	t.mu.Unlock()

	if err := t.store.UpsertIngestCheckpoint(ctx, snapshot); err != nil {
		return fmt.Errorf("upsert live checkpoint relay %s: %w", relayURL, err)
	}

	t.mu.Lock()
	state = t.ensureRelayStateLocked(relayURL)
	state.lastFlush = t.nowFn().UTC()
	if !state.checkpoint.UpdatedAt.After(snapshot.UpdatedAt) {
		state.dirty = false
	}
	t.mu.Unlock()
	return nil
}

func (t *CheckpointTracker) FlushAll(ctx context.Context) error {
	t.mu.Lock()
	relays := make([]string, 0, len(t.byRelay))
	for relayURL := range t.byRelay {
		relays = append(relays, relayURL)
	}
	t.mu.Unlock()

	var firstErr error
	for _, relayURL := range relays {
		if err := t.FlushRelay(ctx, relayURL); err != nil {
			t.log.Warn("live_checkpoint_flush_failed", "relay_url", relayURL, "error", err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (t *CheckpointTracker) ensureRelayStateLocked(relayURL string) *relayCheckpointState {
	if state, ok := t.byRelay[relayURL]; ok {
		return state
	}

	base := model.IngestCheckpoint{
		RelayURL:    relayURL,
		Mode:        model.ModeLive,
		FilterGroup: t.filterGroup,
		Status:      model.CheckpointConnecting,
		UpdatedAt:   t.nowFn().UTC(),
	}
	if existing, err := t.store.GetIngestCheckpoint(
		context.Background(),
		relayURL,
		model.ModeLive,
		t.filterGroup,
	); err == nil && existing != nil {
		base = *existing
	}
	state := &relayCheckpointState{checkpoint: base}
	t.byRelay[relayURL] = state
	return state
}

func ptrString(v string) *string {
	c := v
	return &c
}

func ptrInt64(v int64) *int64 {
	c := v
	return &c
}

func ptrTime(v time.Time) *time.Time {
	c := v
	return &c
}

func normalizeRelayState(state relay.State) string {
	switch state {
	case relay.StateHealthy, relay.StateLagging:
		return model.CheckpointHealthy
	case relay.StateConnecting:
		return model.CheckpointConnecting
	case relay.StateBackingOff:
		return model.CheckpointBackingOff
	case relay.StateErrored:
		return model.CheckpointErrored
	case relay.StateDisconnected:
		return model.CheckpointDisconnected
	case relay.StateDisabled:
		return model.CheckpointDisconnected
	default:
		return string(state)
	}
}

func becameDisconnected(prev string, next string) bool {
	prev = strings.TrimSpace(prev)
	next = strings.TrimSpace(next)
	if prev != model.CheckpointHealthy {
		return false
	}
	return next == model.CheckpointErrored || next == model.CheckpointBackingOff || next == model.CheckpointDisconnected
}

func (t *CheckpointTracker) RecordAnalyticsCoverage(ctx context.Context, url string, start, end time.Time) error {
	store, ok := t.store.(interface {
		SaveAnalyticsRelayCoverage(context.Context, string, string, time.Time, time.Time) error
	})
	if !ok || (t.filterGroup != "default_v1" && t.census == nil) || !end.After(start) {
		return nil
	}
	return store.SaveAnalyticsRelayCoverage(ctx, url, t.filterGroup, start, end)
}
