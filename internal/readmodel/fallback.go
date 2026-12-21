package readmodel

import (
	"context"
	"errors"
)

// ErrFallbackLookupBusy reports that lookup capacity was exhausted before relay I/O.
var ErrFallbackLookupBusy = errors.New("relay fallback lookup capacity exhausted")

// FallbackSurface identifies a bounded set of lookup callers for admission and metrics.
type FallbackSurface string

const (
	FallbackEventByID       FallbackSurface = "event_by_id"
	FallbackEventBatch      FallbackSurface = "event_batch"
	FallbackProfileByPubkey FallbackSurface = "profile_by_pubkey"
	FallbackProfileBatch    FallbackSurface = "profile_batch"
	FallbackProfileSummary  FallbackSurface = "profile_summary"
	FallbackNoteSummary     FallbackSurface = "note_summary"
	FallbackAuthorEvents    FallbackSurface = "author_events"
	FallbackSearch          FallbackSurface = "search"
	FallbackSearchNotes     FallbackSurface = "search_notes"
	FallbackSearchProfiles  FallbackSurface = "search_profiles"
	FallbackSuggestions     FallbackSurface = "search_suggestions"
	FallbackThreadAncestors FallbackSurface = "thread_ancestors"
	FallbackThreadFocus     FallbackSurface = "thread_focus"
)

type fallbackSurfaceKey struct{}

// WithFallbackSurface records the outer caller so a search that uses an exact-ID
// lookup internally retains search priority and attribution.
func WithFallbackSurface(ctx context.Context, surface FallbackSurface) context.Context {
	if _, ok := ctx.Value(fallbackSurfaceKey{}).(FallbackSurface); ok {
		return ctx
	}
	return context.WithValue(ctx, fallbackSurfaceKey{}, surface)
}

// FallbackSurfaceFrom returns the caller recorded for this lookup.
func FallbackSurfaceFrom(ctx context.Context) FallbackSurface {
	if surface, ok := ctx.Value(fallbackSurfaceKey{}).(FallbackSurface); ok {
		return surface
	}
	return "unknown"
}

// Optional identifies surfaces that can return useful results if fallback is shed.
func (s FallbackSurface) Optional() bool {
	switch s {
	case FallbackAuthorEvents, FallbackSearch, FallbackSearchNotes, FallbackSearchProfiles, FallbackSuggestions, FallbackThreadAncestors:
		return true
	default:
		return false
	}
}
