package appapi

import (
	"context"
	"encoding/json"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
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
