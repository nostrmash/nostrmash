package appapi

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/relaylookup"
	"github.com/nostrmash/nostrmash/internal/store"
)

type guardedFallbackReader struct {
	*relaylookup.Client
	store *store.PostgresStore
}

// FetchEventsByIDs keeps batched lookup read-only while enforcing the same
// visibility and deletion evidence required for a signed note read-through.
func (r guardedFallbackReader) FetchEventsByIDs(ctx context.Context, ids []string) (map[string]json.RawMessage, error) {
	found, err := r.Client.FetchEventsByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	now := time.Now().Unix()
	notes := make([]store.GuardedNoteSource, 0, len(found))
	for id, raw := range found {
		var event struct {
			store.GuardedNoteSource
			Kind int        `json:"kind"`
			Tags [][]string `json:"tags"`
		}
		if err := json.Unmarshal(raw, &event); err != nil || event.ID != id {
			delete(found, id)
			continue
		}
		if event.Kind != 1 {
			continue
		}
		if nostr.ParseEventAttributes(id, event.Tags).Expired(now) {
			delete(found, id)
			continue
		}
		notes = append(notes, event.GuardedNoteSource)
	}
	if len(notes) == 0 {
		return found, nil
	}
	visible, err := r.store.GuardedNoteReadThrough(ctx, notes)
	if err != nil {
		return nil, err
	}
	for _, note := range notes {
		if !visible[note.ID] {
			delete(found, note.ID)
		}
	}
	return found, nil
}

type guardedNoteReader interface {
	GuardedNoteReadThrough(context.Context, []store.GuardedNoteSource) (map[string]bool, error)
}

// admitPrimary keeps the summary's existing read-through visibility
// check while offering attributable, public notes to the bounded writer.
func (r *noteRecovery) admitPrimary(
	ctx context.Context,
	note store.GuardedNoteSource,
	tags [][]string,
	observation readmodel.ObservedEvent,
) (json.RawMessage, error) {
	r.evidence.recovered(note, tags, observation.RelayObservations)
	attrs := nostr.ParseEventAttributes(note.ID, tags)
	if attrs.Bridged() {
		if err := r.bridgeDecision(ctx, "summary_bridge"); err != nil {
			if errors.Is(err, readmodel.ErrEventWithheld) {
				r.markers.remember(ctx, note.ID, observation.RawJSON)
				r.evidence.record(note.ID, noteWithheld)
				metrics.IncNoteSummaryAdmission("withheld")
			}
			return nil, err
		}
	}
	if attrs.Expired(time.Now().Unix()) {
		r.evidence.record(note.ID, noteWithheld)
		metrics.IncNoteSummaryAdmission("withheld")
		return nil, readmodel.ErrEventWithheld
	}
	if err := checkPrimaryNoteReadThrough(ctx, r.reader, note); err != nil {
		if errors.Is(err, readmodel.ErrEventWithheld) {
			r.evidence.record(note.ID, noteWithheld)
			metrics.IncNoteSummaryAdmission("withheld")
		}
		return nil, err
	}
	age := time.Since(time.Unix(note.CreatedAt, 0))
	protected := slices.ContainsFunc(tags, func(tag []string) bool {
		return len(tag) != 0 && tag[0] == "-"
	})
	if protected || len(observation.RelayObservations) == 0 {
		r.evidence.record(note.ID, noteReadThrough)
		metrics.IncNoteSummaryAdmission("read_through")
		reason := "unattributed"
		if protected {
			reason = "protected"
		}
		metrics.ObserveRecoveredNoteAge(reason, age)
		return observation.RawJSON, nil
	}

	writeCtx := readmodel.WithAdmissionWorkload(ctx, readmodel.AdmissionPrimaryNote)
	outcome, err := r.persist(writeCtx, note.ID, observation.RelayObservations)
	switch {
	case err == nil:
		metrics.IncNoteSummaryAdmission("admitted")
		metrics.ObserveRecoveredNoteAge("admitted", age)
	case errors.Is(err, readmodel.ErrEventWithheld):
		r.evidence.record(note.ID, noteWithheld)
		metrics.IncNoteSummaryAdmission("withheld")
		metrics.ObserveRecoveredNoteAge("withheld", age)
		return nil, err
	case errors.Is(err, readmodel.ErrLookupReadThrough):
		metrics.IncNoteSummaryAdmission("read_through")
		reason := "read_through"
		if errors.Is(err, readmodel.ErrLookupOutsideRetention) {
			reason = "outside_retention"
			r.evidence.record(note.ID, noteOutsideRetention)
		} else {
			r.evidence.record(note.ID, noteReadThrough)
		}
		metrics.ObserveRecoveredNoteAge(reason, age)
	default:
		reason, transient := hydration.LookupAdmissionFailure(err)
		metrics.IncNoteRecovery("foreground", reason)
		metrics.ObserveRecoveredNoteAge("write_failed", age)
		if errors.Is(err, readmodel.ErrLookupTrustExcluded) {
			r.evidence.record(note.ID, noteTrustExcluded)
		} else if !outcome.Present {
			if transient {
				r.enqueue(note, observation.RelayObservations, pressureRefusal(reason))
			} else {
				r.evidence.record(note.ID, noteAdmissionUnsuccessful)
			}
		}
		// Pressure can leave the note readable under the existing policy.
		// Recheck for a deletion before returning it to the caller.
		verifyErr := checkPrimaryNoteReadThrough(ctx, r.reader, note)
		if verifyErr == nil && attrs.Expired(time.Now().Unix()) {
			verifyErr = readmodel.ErrEventWithheld
		}
		if errors.Is(err, hydration.ErrSummaryLeaseHeld) {
			// Report the visibility decision separately from the refused write.
			result := "visible"
			if errors.Is(verifyErr, readmodel.ErrEventWithheld) {
				result = "withheld"
			} else if verifyErr != nil {
				result = "unavailable"
			}
			metrics.IncLookupAdmission(string(readmodel.AdmissionPrimaryNote), "summary_lease_recheck", result)
		}
		if verifyErr != nil {
			if errors.Is(verifyErr, readmodel.ErrEventWithheld) {
				r.evidence.record(note.ID, noteWithheld)
				metrics.IncNoteSummaryAdmission("withheld")
			}
			return nil, verifyErr
		}
		metrics.IncNoteSummaryAdmission("write_failed")
	}
	return observation.RawJSON, nil
}

func checkPrimaryNoteReadThrough(ctx context.Context, reader guardedNoteReader, note store.GuardedNoteSource) error {
	visible, err := reader.GuardedNoteReadThrough(ctx, []store.GuardedNoteSource{note})
	if err != nil {
		return err
	}
	if !visible[note.ID] {
		return readmodel.ErrEventWithheld
	}
	return nil
}

// The exact route requires a writer disposition for an attributable note.
// A busy writer cannot confirm whether that receipt passes canonical trust.
func admitExactNote(
	ctx context.Context,
	persist func(context.Context, string, []readmodel.RelayEventObservation) (hydration.NoteAdmission, error),
	id string,
	observation readmodel.ObservedEvent,
) (json.RawMessage, error) {
	outcome, err := persist(ctx, id, observation.RelayObservations)
	if err == nil || errors.Is(err, readmodel.ErrLookupReadThrough) {
		return observation.RawJSON, err
	}
	if errors.Is(err, readmodel.ErrEventWithheld) {
		return nil, err
	}
	reason, _ := hydration.LookupAdmissionFailure(err)
	stage := "write_admission"
	if outcome.Present {
		stage = "write_follow_up"
	}
	return nil, &readmodel.LookupWriteError{Err: err, Stage: stage, Reason: reason}
}

// bridgeDecision can only withhold a verified note or require the ordinary
// checks to continue. Never turn a missing or ambiguous policy into a miss.
func (r *noteRecovery) bridgeDecision(ctx context.Context, stage string) error {
	err := readmodel.ErrBridgePolicyUnavailable
	if r.checkBridge != nil {
		err = r.checkBridge(ctx)
	}
	switch {
	case err == nil:
		metrics.IncLookupAdmission(string(readmodel.AdmissionPrimaryNote), stage, "continue")
		return nil
	case errors.Is(err, readmodel.ErrEventWithheld):
		metrics.IncLookupAdmission(string(readmodel.AdmissionPrimaryNote), stage, "withheld")
		return readmodel.ErrEventWithheld
	default:
		metrics.IncLookupAdmission(string(readmodel.AdmissionPrimaryNote), stage, "unavailable")
		return &readmodel.LookupWriteError{Err: readmodel.ErrBridgePolicyUnavailable, Stage: "write_admission", Reason: "policy_unavailable"}
	}
}

type guardedEventReader interface {
	guardedNoteReader
	GuardedNoteVisible(context.Context, string, string, int64) (bool, error)
}

func (r *noteRecovery) admitGuardedEvent(ctx context.Context, reader guardedEventReader, note store.GuardedNoteSource, tags [][]string, observation readmodel.ObservedEvent) (json.RawMessage, error) {
	attrs := nostr.ParseEventAttributes(note.ID, tags)
	if readmodel.FallbackSurfaceFrom(ctx) == readmodel.FallbackEventByID && attrs.Bridged() {
		if err := r.bridgeDecision(ctx, "exact_bridge"); err != nil {
			return nil, err
		}
	}
	visible, err := reader.GuardedNoteVisible(ctx, note.ID, note.Pubkey, note.CreatedAt)
	if err != nil {
		return nil, err
	}
	if !visible || attrs.Expired(time.Now().Unix()) {
		return nil, readmodel.ErrEventWithheld
	}
	if slices.ContainsFunc(tags, func(tag []string) bool {
		return len(tag) != 0 && tag[0] == "-"
	}) {
		allowed, err := reader.GuardedNoteReadThrough(ctx, []store.GuardedNoteSource{{
			ID: note.ID, Pubkey: note.Pubkey, CreatedAt: note.CreatedAt,
		}})
		if err != nil {
			return nil, err
		}
		if !allowed[note.ID] {
			return nil, readmodel.ErrEventWithheld
		}
		return observation.RawJSON, nil
	}
	if len(observation.RelayObservations) == 0 {
		return nil, readmodel.ErrEventWithheld
	}
	writeCtx := ctx
	if readmodel.FallbackSurfaceFrom(ctx) == readmodel.FallbackEventByID {
		writeCtx = readmodel.WithAdmissionWorkload(ctx, readmodel.AdmissionPrimaryNote)
	}
	return admitExactNote(writeCtx, r.write, note.ID, observation)
}
