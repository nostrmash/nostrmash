package appapi

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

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

// admitRecoveredPrimaryNote keeps the summary's existing read-through visibility
// check while offering attributable, public notes to the bounded writer.
func admitRecoveredPrimaryNote(
	ctx context.Context,
	reader guardedNoteReader,
	persist func(context.Context, string, []readmodel.RelayEventObservation) error,
	note store.GuardedNoteSource,
	tags [][]string,
	observation readmodel.ObservedEvent,
) (json.RawMessage, error) {
	if nostr.ParseEventAttributes(note.ID, tags).Expired(time.Now().Unix()) {
		metrics.IncNoteSummaryAdmission("withheld")
		return nil, readmodel.ErrEventWithheld
	}
	if err := checkPrimaryNoteReadThrough(ctx, reader, note); err != nil {
		return nil, err
	}
	protected := slices.ContainsFunc(tags, func(tag []string) bool {
		return len(tag) != 0 && tag[0] == "-"
	})
	if protected || len(observation.RelayObservations) == 0 {
		metrics.IncNoteSummaryAdmission("read_through")
		return observation.RawJSON, nil
	}

	err := persist(ctx, note.ID, observation.RelayObservations)
	switch {
	case err == nil:
		metrics.IncNoteSummaryAdmission("admitted")
	case errors.Is(err, readmodel.ErrEventWithheld):
		metrics.IncNoteSummaryAdmission("withheld")
		return nil, err
	case errors.Is(err, readmodel.ErrLookupReadThrough):
		metrics.IncNoteSummaryAdmission("read_through")
	default:
		// Pressure or an admission failure can leave a note readable by
		// the existing summary policy. Recheck for a concurrent deletion.
		if err := checkPrimaryNoteReadThrough(ctx, reader, note); err != nil {
			return nil, err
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
		metrics.IncNoteSummaryAdmission("withheld")
		return readmodel.ErrEventWithheld
	}
	return nil
}
