package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

// Lookup ancestry is optional coverage. A bounded walk over the signed tags can
// find gaps before the asynchronous thread projection catches up. Ordinary
// ingest retains its direct-parent check and does not walk threads.
func markMissingLifecycleLookupAncestors(ctx context.Context, tx pgx.Tx, event *nostr.Event, now time.Time, result *LifecycleIntakeResult) error {
	const maxAncestors = 16
	// An entry remains false until its complete ancestry has been checked.
	// Edges to an active entry indicate a cycle rather than a complete thread.
	checked := map[string]bool{event.ID: false}
	var check func([][]string) (bool, error)
	check = func(tags [][]string) (bool, error) {
		refs := nostr.DeriveETagReferences(tags)
		for _, id := range [2]string{nostr.FirstETagByRelation(refs, "reply"), nostr.FirstETagByRelation(refs, "root")} {
			if id == "" {
				continue
			}
			if complete, known := checked[id]; known {
				if !complete {
					return false, nil
				}
				continue
			}
			if len(checked)-1 >= maxAncestors {
				return false, nil
			}
			checked[id] = false
			ancestor := nostr.Event{ID: id, Kind: 1}
			var signedTags []byte
			err := tx.QueryRow(ctx, `SELECT pubkey, created_at, raw_json->'tags'
			    FROM events WHERE id=$1 AND kind=1`, id).Scan(&ancestor.Pubkey, &ancestor.CreatedAt, &signedTags)
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			if len(signedTags) == 0 || string(signedTags) == "null" {
				return false, nil
			}
			if err := json.Unmarshal(signedTags, &ancestor.Tags); err != nil {
				return false, err
			}
			for _, tag := range ancestor.Tags {
				if len(tag) != 0 && tag[0] == "-" {
					return false, nil
				}
			}
			if nostr.ParseEventAttributes(id, ancestor.Tags).Expired(now.Unix()) {
				return false, nil
			}
			visible, err := guardedNoteVisible(ctx, tx, id, ancestor.Pubkey, ancestor.CreatedAt)
			if err != nil || !visible {
				return false, err
			}
			pending, complete, err := lifecycleDeletionEvidence(ctx, tx, &ancestor)
			if err != nil || pending || !complete {
				return false, err
			}
			complete, err = check(ancestor.Tags)
			if err != nil || !complete {
				return false, err
			}
			checked[id] = true
		}
		return true, nil
	}
	complete, err := check(event.Tags)
	result.MissingAncestors = !complete
	return err
}
