package readmodel

import (
	"context"
	"errors"
	"time"
)

// Contact lookup can receive more EVENT frames than the relay request limit.
// Reserve evidence space for every frame across one bounded observation.
const (
	MaxContactLookupRoutes         = 3
	MaxContactLookupFramesPerRoute = 16
	MaxContactLookupFrames         = MaxContactLookupRoutes * MaxContactLookupFramesPerRoute
)

// ErrFallbackLookupBusy reports that lookup capacity was exhausted before relay I/O.
var ErrFallbackLookupBusy = errors.New("relay fallback lookup capacity exhausted")

// ErrFallbackLookupIncomplete reports that the selected relay queries could not confirm a miss.
var ErrFallbackLookupIncomplete = errors.New("relay fallback lookup incomplete")

// ErrDirectLookupUnavailable reports that a direct lookup could not establish whether the entity exists.
var ErrDirectLookupUnavailable = errors.New("direct lookup temporarily unavailable")

// ErrProfileLookupCompletedMiss means the public profile reader completed
// its effective relay scope. This is separate from projection or policy misses.
var ErrProfileLookupCompletedMiss = errors.New("profile lookup completed without metadata")

type exactSearchStatusKey struct{}

// WithExactSearchStatus requests completion evidence for an exact search.
// It does not grant primary admission, ranking, refresh or persistence.
func WithExactSearchStatus(ctx context.Context) context.Context {
	return context.WithValue(ctx, exactSearchStatusKey{}, true)
}

func WantsExactSearchStatus(ctx context.Context) bool {
	want, _ := ctx.Value(exactSearchStatusKey{}).(bool)
	switch FallbackSurfaceFrom(ctx) {
	case FallbackSearch, FallbackSearchNotes, FallbackSearchProfiles:
		return want
	default:
		return false
	}
}

type profileMissEvidenceKey struct{}

func WithProfileMissEvidence(ctx context.Context) context.Context {
	return context.WithValue(ctx, profileMissEvidenceKey{}, true)
}

func WantsProfileMissEvidence(ctx context.Context) bool {
	want, _ := ctx.Value(profileMissEvidenceKey{}).(bool)
	return want && FallbackSurfaceFrom(ctx) == FallbackProfileSummary && DirectLookupCaller(ctx, "profile") != ""
}

// FallbackSurface identifies a bounded set of lookup callers for admission and metrics.
type FallbackSurface string

const (
	FallbackEventByID       FallbackSurface = "event_by_id"
	FallbackEventBatch      FallbackSurface = "event_batch"
	FallbackProfileByPubkey FallbackSurface = "profile_by_pubkey"
	FallbackProfileBatch    FallbackSurface = "profile_batch"
	FallbackProfileRefresh  FallbackSurface = "profile_refresh"
	FallbackRelayEvaluation FallbackSurface = "relay_evaluation"
	FallbackProfileSummary  FallbackSurface = "profile_summary"
	FallbackNoteSummary     FallbackSurface = "note_summary"
	FallbackNoteEnrichment  FallbackSurface = "note_summary_enrichment"
	FallbackAuthorEvents    FallbackSurface = "author_events"
	FallbackContactList     FallbackSurface = "contact_list"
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
	case FallbackAuthorEvents, FallbackContactList, FallbackSearch, FallbackSearchNotes, FallbackSearchProfiles,
		FallbackSuggestions, FallbackThreadAncestors, FallbackNoteEnrichment, FallbackProfileRefresh, FallbackRelayEvaluation:
		return true
	default:
		return false
	}
}

// LookupOrigin attributes initial locality without changing fallback priority.
type LookupOrigin string

const (
	LookupOriginNative LookupOrigin = "native"
	LookupOriginPrimal LookupOrigin = "primal"
)

type lookupOriginKey struct{}

func WithLookupOrigin(ctx context.Context, origin LookupOrigin) context.Context {
	return context.WithValue(ctx, lookupOriginKey{}, origin)
}

func LookupOriginFrom(ctx context.Context) LookupOrigin {
	switch origin, _ := ctx.Value(lookupOriginKey{}).(LookupOrigin); origin {
	case LookupOriginNative, LookupOriginPrimal:
		return origin
	default:
		return "internal"
	}
}

// NativeThreadFocus asks for a conclusive miss on the native thread head.
// It does not grant direct admission or apply to a missing ancestor.
func NativeThreadFocus(ctx context.Context) bool {
	return FallbackSurfaceFrom(ctx) == FallbackThreadFocus && LookupOriginFrom(ctx) == LookupOriginNative
}

type directLookupCallerKey struct{}
type directRequest struct {
	caller  string
	started time.Time
}

// DirectLookupStarted returns the primary handler boundary, before any local
// read. Secondary lookups have no separate return demand.
func DirectLookupStarted(ctx context.Context) time.Time {
	r, _ := ctx.Value(directLookupCallerKey{}).(directRequest)
	return r.started
}

// WithDirectLookup enables detailed outcomes for the primary entity of a native lookup route.
func WithDirectLookup(ctx context.Context, surface FallbackSurface, caller string) context.Context {
	return context.WithValue(WithFallbackSurface(ctx, surface), directLookupCallerKey{}, directRequest{caller, time.Now()})
}

// WithNoteSummaryEnrichment uses optional capacity for an already resolved note's enrichment.
func WithNoteSummaryEnrichment(ctx context.Context) context.Context {
	return context.WithValue(ctx, fallbackSurfaceKey{}, FallbackNoteEnrichment)
}

func DirectLookupCaller(ctx context.Context, entity string) string {
	switch FallbackSurfaceFrom(ctx) {
	case FallbackEventByID, FallbackNoteSummary:
		if entity != "event" {
			return ""
		}
	case FallbackProfileByPubkey, FallbackProfileSummary:
		if entity != "profile" {
			return ""
		}
	default:
		return ""
	}
	r, _ := ctx.Value(directLookupCallerKey{}).(directRequest)
	return r.caller
}
