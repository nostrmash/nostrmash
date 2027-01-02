package query

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/logging"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const (
	fallbackEntityEvent   = "event"
	fallbackEntityProfile = "profile"

	fallbackResultHit   = "hit"
	fallbackResultMiss  = "miss"
	fallbackResultError = "error"
)

func observeFallbackAttemptByEntity(entityType string) {
	metrics.IncLookupFallbackAttempt(entityType)
}

func observeFallbackResultByEntity(entityType, resultClass string, d time.Duration) {
	if resultClass != fallbackResultHit && resultClass != fallbackResultMiss && resultClass != fallbackResultError {
		resultClass = fallbackResultError
	}
	metrics.IncLookupFallbackResult(entityType, resultClass)
	metrics.ObserveLookupFallbackLatency(entityType, d)
}

func observeDirectLookup(ctx context.Context, entity, result string) {
	if caller := readmodel.DirectLookupCaller(ctx, entity); caller != "" {
		metrics.IncDirectLookupOutcome(string(readmodel.FallbackSurfaceFrom(ctx)), caller, result)
	}
	if readmodel.LookupOriginFrom(ctx) == readmodel.LookupOriginPrimal {
		surface := readmodel.FallbackProfileByPubkey
		if entity == fallbackEntityEvent {
			surface = readmodel.FallbackEventByID
		}
		if result == "relay_miss" {
			result = "relay_unconfirmed"
		}
		observePrimalLookup(ctx, surface, result)
	}
}

func observePrimalLookup(ctx context.Context, surface readmodel.FallbackSurface, result string) {
	if readmodel.LookupOriginFrom(ctx) == readmodel.LookupOriginPrimal {
		metrics.IncPrimalLookupOutcome(string(surface), result)
	}
}

func observeInitialLocal(ctx context.Context, lookup readmodel.FallbackSurface, err error) {
	surface := lookup
	switch outer := readmodel.FallbackSurfaceFrom(ctx); outer {
	case readmodel.FallbackNoteEnrichment:
		if lookup == readmodel.FallbackEventByID || lookup == readmodel.FallbackEventBatch {
			surface = "note_enrichment_events"
		} else {
			surface = "note_enrichment_profiles"
		}
	case readmodel.FallbackNoteSummary, readmodel.FallbackProfileSummary,
		readmodel.FallbackThreadFocus, readmodel.FallbackThreadAncestors:
		surface = outer
	case readmodel.FallbackSearch, readmodel.FallbackSearchNotes, readmodel.FallbackSearchProfiles, readmodel.FallbackSuggestions:
		if lookup == readmodel.FallbackEventByID {
			surface = "search_exact_event"
		} else {
			surface = "search_profile"
		}
	}
	result := "hit"
	switch {
	case errors.Is(err, readmodel.ErrNotFound):
		result = "miss"
	case err != nil:
		result = "error"
	}
	metrics.IncLookupInitialLocal(string(surface), string(readmodel.LookupOriginFrom(ctx)), result)
}

var errSearchLookupUnavailable = errors.New("lookup_unavailable")

func directFallbackFailure(ctx context.Context, surface, entity, key string, err, miss error) error {
	if readmodel.DirectLookupCaller(ctx, entity) == "" {
		observeDirectLookup(ctx, entity, fallbackFailureResult(err))
		if readmodel.WantsExactSearchStatus(ctx) {
			section := "notes"
			if entity == fallbackEntityProfile {
				section = "profiles"
			}
			// Only a fixed code goes to the public search response.
			readmodel.SearchDiagnosticsFrom(ctx).SetSectionError(section, errSearchLookupUnavailable)
			if errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
				return miss
			}
		}
		logFallbackInfraFailure(ctx, surface, entity, key, err, true)
		return miss
	}
	result := fallbackFailureResult(err)
	observeDirectLookup(ctx, entity, result)
	if !errors.Is(err, readmodel.ErrFallbackLookupIncomplete) {
		logFallbackInfraFailure(ctx, surface, entity, key, err, false)
	}
	return fmt.Errorf("%w: %w", readmodel.ErrDirectLookupUnavailable, err)
}

func fallbackFailureResult(err error) string {
	result := "relay_error"
	var write *readmodel.LookupWriteError
	switch {
	case errors.As(err, &write):
		result = write.Stage
	case errors.Is(err, readmodel.ErrFallbackLookupBusy):
		result = "busy"
	case errors.Is(err, context.DeadlineExceeded):
		result = "timeout"
	case errors.Is(err, context.Canceled):
		result = "canceled"
	case errors.Is(err, readmodel.ErrFallbackLookupIncomplete):
		result = "incomplete"
	}
	return result
}

// Classify a writer failure before considering any wrapped deadline or cancellation.
// A follow-up receipt can fail after the first receipt has already been accepted.
func observeNativeThreadFailure(err error) {
	var write *readmodel.LookupWriteError
	if !errors.As(err, &write) {
		metrics.IncNativeThreadFocusFailure(fallbackFailureResult(err))
		return
	}
	cause := "writer_other"
	switch write.Stage {
	case "write_follow_up":
		cause = "writer_follow_up"
	case "write_admission":
		switch write.Reason {
		case "caller_busy", "rate_limited", "timeout":
			cause = "writer_" + write.Reason
		}
	}
	metrics.IncNativeThreadFocusFailure(cause)
}

func logFallbackInfraFailure(
	ctx context.Context,
	surface string,
	entityType string,
	entityKey string,
	err error,
	degradedToNotFound bool,
) {
	if err == nil {
		return
	}
	log := logging.WithRequestID(ctx, slog.Default())
	log.Warn(
		"query_fallback_lookup_failed",
		"surface", surface,
		"entity_type", entityType,
		"entity_key", strings.TrimSpace(entityKey),
		"error_class", classifyFallbackError(err),
		"error_message", err.Error(),
		"degraded_to_not_found", degradedToNotFound,
	)
}

func logFallbackBatchInfraFailure(
	ctx context.Context,
	surface string,
	entityType string,
	entityKeys []string,
	err error,
	degradedToNotFound bool,
) {
	if err == nil {
		return
	}
	keys := make([]string, 0, len(entityKeys))
	for _, key := range entityKeys {
		normalized := strings.TrimSpace(key)
		if normalized == "" {
			continue
		}
		keys = append(keys, normalized)
	}
	log := logging.WithRequestID(ctx, slog.Default())
	log.Warn(
		"query_fallback_lookup_failed",
		"surface", surface,
		"entity_type", entityType,
		"entity_keys", keys,
		"entity_count", len(keys),
		"error_class", classifyFallbackError(err),
		"error_message", err.Error(),
		"degraded_to_not_found", degradedToNotFound,
	)
}

func classifyFallbackError(err error) string {
	var write *readmodel.LookupWriteError
	switch {
	case errors.As(err, &write):
		return write.Stage + "_" + write.Reason
	case errors.Is(err, readmodel.ErrFallbackLookupBusy):
		return "capacity_exhausted"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	message := strings.ToLower(err.Error())
	switch {
	case strings.Contains(message, "all fallback relay queries failed"):
		return "relay_exhausted"
	case strings.Contains(message, "dial relay"):
		return "transport"
	case strings.Contains(message, "write fallback req"):
		return "protocol_write"
	case strings.Contains(message, "read"):
		return "protocol_read"
	default:
		return "unknown"
	}
}
