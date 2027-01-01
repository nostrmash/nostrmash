package appapi

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func (r guardedFallbackReader) FetchEventsByAuthor(ctx context.Context, author string, kinds []int, limit int) ([]json.RawMessage, error) {
	return r.FetchEventsByAuthorOnRelays(ctx, author, kinds, limit, nil)
}

// Author fallback is read-only. The relay client has verified the signatures,
// author and kinds. A verified signature alone cannot establish visibility.
func (r guardedFallbackReader) FetchEventsByAuthorOnRelays(ctx context.Context, author string, kinds []int, limit int, extra []string) ([]json.RawMessage, error) {
	rows, err := r.Client.FetchEventsByAuthorOnRelays(ctx, author, kinds, limit, extra)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return r.visibleAuthorRows(ctx, rows)
}

func (r guardedFallbackReader) visibleAuthorRows(ctx context.Context, rows []json.RawMessage) ([]json.RawMessage, error) {
	type candidate struct {
		id    string
		attrs nostr.EventAttributes
	}
	checks := make([]candidate, len(rows))
	notes := make([]store.GuardedNoteSource, 0, len(rows))
	var checked, withheld bool
	now := time.Now().Unix()
	for i, raw := range rows {
		var row struct {
			store.GuardedNoteSource
			Kind int        `json:"kind"`
			Tags [][]string `json:"tags"`
		}
		if err := json.Unmarshal(raw, &row); err != nil || row.ID == "" {
			return nil, readmodel.ErrAuthorVisibilityUnavailable
		}
		if row.Kind != 1 {
			continue
		}
		attrs := nostr.ParseEventAttributes(row.ID, row.Tags)
		checks[i] = candidate{row.ID, attrs}
		if attrs.Expired(now) {
			continue
		}
		if attrs.Bridged() {
			if !checked {
				if r.checkBridge == nil {
					return nil, readmodel.ErrAuthorVisibilityUnavailable
				}
				err := r.checkBridge(ctx)
				withheld = errors.Is(err, readmodel.ErrEventWithheld)
				if err != nil && !withheld {
					return nil, readmodel.ErrAuthorVisibilityUnavailable
				}
				checked = true
			}
			if withheld {
				continue
			}
		}
		notes = append(notes, row.GuardedNoteSource)
	}
	var visible map[string]bool
	if len(notes) > 0 {
		if r.store == nil {
			return nil, readmodel.ErrAuthorVisibilityUnavailable
		}
		var err error
		visible, err = r.store.GuardedNoteReadThrough(ctx, notes)
		if err != nil || visible == nil {
			return nil, readmodel.ErrAuthorVisibilityUnavailable
		}
	}
	if ctx.Err() != nil {
		return nil, readmodel.ErrAuthorVisibilityUnavailable
	}
	now = time.Now().Unix()
	kept := rows[:0]
	for i, c := range checks {
		if c.id == "" || (visible[c.id] && !c.attrs.Expired(now) && !(withheld && c.attrs.Bridged())) {
			kept = append(kept, rows[i])
		}
	}
	return kept, nil
}
