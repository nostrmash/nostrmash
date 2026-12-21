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
	if nostr.ParseEventAttributes(note.ID, tags).Expired(time.Now().Unix()) {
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
	outcome, err := r.persist(writeCtx, note, observation.RelayObservations)
	switch {
	case err == nil:
		if outcome.Present && !outcome.Inserted {
			r.evidence.record(note.ID, noteAlreadyLocal)
		}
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
		if transient {
			r.enqueue(note, observation.RelayObservations)
		} else if errors.Is(err, readmodel.ErrLookupTrustExcluded) {
			r.evidence.record(note.ID, noteTrustExcluded)
		} else {
			r.evidence.record(note.ID, noteAdmissionUnsuccessful)
		}
		metrics.IncNoteSummaryAdmission("write_failed")
	}
	// A shared writer result never carries the caller's visibility decision.
	if nostr.ParseEventAttributes(note.ID, tags).Expired(time.Now().Unix()) {
		r.evidence.record(note.ID, noteWithheld)
		return nil, readmodel.ErrEventWithheld
	}
	if err := checkPrimaryNoteReadThrough(ctx, r.reader, note); err != nil {
		if errors.Is(err, readmodel.ErrEventWithheld) {
			r.evidence.record(note.ID, noteWithheld)
		}
		return nil, err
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
