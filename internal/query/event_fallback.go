package query

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/traceutil"
)

func (s eventService) getEventWithFallback(ctx context.Context, eventID string) (json.RawMessage, bool, error) {
	raw, err := s.reader.GetEventRawByID(ctx, eventID)
	observeInitialLocal(ctx, readmodel.FallbackEventByID, err)
	if s.observeNoteLocalLookup != nil && readmodel.FallbackSurfaceFrom(ctx) == readmodel.FallbackNoteSummary {
		s.observeNoteLocalLookup(ctx, eventID, err)
	}
	if err == nil {
		metrics.ObserveLookupLocal("event_by_id", true)
		observeDirectLookup(ctx, fallbackEntityEvent, "local_hit")
		return raw, true, nil
	}
	if !errors.Is(err, readmodel.ErrNotFound) {
		observeDirectLookup(ctx, fallbackEntityEvent, "local_error")
		return nil, false, err
	}
	metrics.ObserveLookupLocal("event_by_id", false)
	raw, err = s.fetchMissingEvent(ctx, eventID, err)
	return raw, false, err
}

func (s eventService) fetchMissingEvent(ctx context.Context, eventID string, miss error) (json.RawMessage, error) {
	if s.fallback == nil {
		observeDirectLookup(ctx, fallbackEntityEvent, "fallback_disabled")
		return nil, miss
	}
	allowed, strict := s.policy.eventAdmission(fallbackLookupDirect)
	if !allowed {
		observeDirectLookup(ctx, fallbackEntityEvent, "policy_miss")
		return nil, miss
	}
	maxAttempts, maxTimeBudget := s.policy.executionBounds(strict)

	started := time.Now()
	ctx = readmodel.WithFallbackSurface(ctx, readmodel.FallbackEventByID)
	fallbackCtx, fallbackSpan := traceutil.StartSpan(ctx, "query.get_event_by_id.fallback", traceutil.KV("fallback.surface", "event_by_id"))
	budgetCtx, cancel := withFallbackTimeBudget(fallbackCtx, maxTimeBudget)
	defer cancel()

	var lastErr error
	result := "relay_miss"
	for attempt := 0; attempt < maxAttempts; attempt++ {
		observeFallbackAttemptByEntity(fallbackEntityEvent)
		var raw json.RawMessage
		var fallbackErr error
		if s.guardedLookup != nil {
			raw, fallbackErr = s.guardedLookup(budgetCtx, eventID)
			if len(raw) != 0 && errors.Is(fallbackErr, readmodel.ErrLookupReadThrough) {
				fallbackErr = nil
			}
		} else {
			var foundByID map[string]json.RawMessage
			foundByID, fallbackErr = s.fallback.FetchEventsByIDs(budgetCtx, []string{eventID})
			raw = foundByID[eventID]
		}
		if fallbackErr != nil {
			if errors.Is(fallbackErr, readmodel.ErrEventWithheld) {
				result = "policy_miss"
				if readmodel.DirectLookupCaller(ctx, fallbackEntityEvent) != "" || readmodel.WantsExactSearchStatus(ctx) {
					lastErr = nil
				}
				break
			}
			lastErr = fallbackErr
			if budgetCtx.Err() != nil || errors.Is(fallbackErr, readmodel.ErrBridgePolicyUnavailable) {
				break
			}
			continue
		}
		if len(raw) > 0 {
			fallbackSpan.End(nil)
			observeFallbackResultByEntity(fallbackEntityEvent, fallbackResultHit, time.Since(started))
			if s.guardedLookup == nil {
				s.persistFallbackEvent(ctx, eventID, raw)
			}
			observeDirectLookup(ctx, fallbackEntityEvent, "relay_hit")
			return raw, nil
		}
		if readmodel.DirectLookupCaller(ctx, fallbackEntityEvent) != "" || readmodel.WantsExactSearchStatus(ctx) {
			lastErr = nil
		}
		if budgetCtx.Err() != nil {
			break
		}
	}
	fallbackSpan.End(lastErr)
	if lastErr != nil {
		observeFallbackResultByEntity(fallbackEntityEvent, fallbackResultError, time.Since(started))
		return nil, directFallbackFailure(ctx, "event_by_id", fallbackEntityEvent, eventID, lastErr, miss)
	}
	observeFallbackResultByEntity(fallbackEntityEvent, fallbackResultMiss, time.Since(started))
	observeDirectLookup(ctx, fallbackEntityEvent, result)
	return nil, miss
}

func (s eventService) persistFallbackEvent(_ context.Context, eventID string, raw json.RawMessage) {
	if s.persister == nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.persister.PersistFallbackEvent(ctx, eventID, raw); err != nil {
			slog.Warn("persist_fallback_event_failed",
				"event_id", eventID,
				"error", err.Error(),
			)
		} else {
			slog.Info("persist_fallback_event_ok", "event_id", eventID)
		}
	}()
}

func (s eventService) mergeEventsWithFallback(ctx context.Context, normalizedIDs []string, found map[string]json.RawMessage) (map[string]json.RawMessage, error) {
	missing := make([]string, 0)
	for _, id := range normalizedIDs {
		if _, ok := found[id]; ok {
			continue
		}
		missing = append(missing, id)
	}
	origin := string(readmodel.LookupOriginFrom(ctx))
	metrics.AddLookupBatchKeys(fallbackEntityEvent, origin, "local_hit", len(normalizedIDs)-len(missing))
	if len(missing) == 0 {
		metrics.ObserveLookupLocal("event_batch", true)
		observeInitialLocal(ctx, readmodel.FallbackEventBatch, nil)
		observePrimalLookup(ctx, readmodel.FallbackEventBatch, "local_hit")
		return found, nil
	}
	metrics.ObserveLookupLocal("event_batch", false)
	observeInitialLocal(ctx, readmodel.FallbackEventBatch, readmodel.ErrNotFound)
	if s.fallback == nil {
		metrics.AddLookupBatchKeys(fallbackEntityEvent, origin, "fallback_disabled", len(missing))
		observePrimalLookup(ctx, readmodel.FallbackEventBatch, "fallback_disabled")
		return found, nil
	}
	allowed, strict := s.policy.eventAdmission(fallbackLookupDirect)
	if !allowed {
		metrics.AddLookupBatchKeys(fallbackEntityEvent, origin, "policy_miss", len(missing))
		observePrimalLookup(ctx, readmodel.FallbackEventBatch, "policy_miss")
		return found, nil
	}
	maxAttempts, maxTimeBudget := s.policy.executionBounds(strict)

	started := time.Now()
	ctx = readmodel.WithFallbackSurface(ctx, readmodel.FallbackEventBatch)
	fallbackCtx, fallbackSpan := traceutil.StartSpan(ctx, "query.get_event_batch.fallback", traceutil.KV("fallback.surface", "event_batch"))
	budgetCtx, cancel := withFallbackTimeBudget(fallbackCtx, maxTimeBudget)
	defer cancel()

	remaining := append([]string(nil), missing...)
	fallbackFound := make(map[string]json.RawMessage, len(missing))
	var lastErr error
	for attempt := 0; attempt < maxAttempts && len(remaining) > 0; attempt++ {
		observeFallbackAttemptByEntity(fallbackEntityEvent)
		attemptFound, fallbackErr := s.fallback.FetchEventsByIDs(budgetCtx, remaining)
		if fallbackErr != nil {
			lastErr = fallbackErr
			if budgetCtx.Err() != nil {
				break
			}
			continue
		}
		nextRemaining := make([]string, 0, len(remaining))
		for _, id := range remaining {
			raw, ok := attemptFound[id]
			if !ok {
				nextRemaining = append(nextRemaining, id)
				continue
			}
			fallbackFound[id] = raw
		}
		remaining = nextRemaining
		if budgetCtx.Err() != nil {
			break
		}
	}
	fallbackSpan.End(lastErr)
	if lastErr != nil {
		observeFallbackResultByEntity(fallbackEntityEvent, fallbackResultError, time.Since(started))
		logFallbackBatchInfraFailure(ctx, "event_batch", fallbackEntityEvent, missing, lastErr, true)
		metrics.AddLookupBatchKeys(fallbackEntityEvent, origin, fallbackFailureResult(lastErr), len(missing))
		observePrimalLookup(ctx, readmodel.FallbackEventBatch, fallbackFailureResult(lastErr))
		return found, nil
	}
	// Only keys in remaining can enter fallbackFound. A previous attempt
	// error discards accumulated results on the existing return path above.
	metrics.AddLookupBatchKeys(fallbackEntityEvent, origin, "relay_hit", len(fallbackFound))
	metrics.AddLookupBatchKeys(fallbackEntityEvent, origin, "relay_unconfirmed", len(missing)-len(fallbackFound))
	if len(fallbackFound) == 0 {
		observePrimalLookup(ctx, readmodel.FallbackEventBatch, "relay_unconfirmed")
		observeFallbackResultByEntity(fallbackEntityEvent, fallbackResultMiss, time.Since(started))
		return found, nil
	}
	recovered := 0
	for _, id := range missing {
		if _, ok := fallbackFound[id]; ok {
			recovered++
		}
	}
	if recovered == 0 {
		observePrimalLookup(ctx, readmodel.FallbackEventBatch, "relay_unconfirmed")
		observeFallbackResultByEntity(fallbackEntityEvent, fallbackResultMiss, time.Since(started))
		return found, nil
	}
	observeFallbackResultByEntity(fallbackEntityEvent, fallbackResultHit, time.Since(started))
	result := "relay_partial"
	if recovered == len(missing) {
		result = "relay_hit"
	}
	observePrimalLookup(ctx, readmodel.FallbackEventBatch, result)
	for id, raw := range fallbackFound {
		found[id] = raw
		s.persistFallbackEvent(ctx, id, raw)
	}
	return found, nil
}
