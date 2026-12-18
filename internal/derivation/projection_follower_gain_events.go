package derivation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/contactlist"
)

// recordFollowerListTransitionTx compares two known authoritative lists. A
// kind-3 publication bounds a transition in time but does not establish when
// a particular follow occurred. Compare signed lists so repairing an edge
// projection cannot look like audience growth.
func (h *Handlers) recordFollowerListTransitionTx(
	ctx context.Context,
	tx pgx.Tx,
	author, previousID, winnerID string,
	contacts []string,
	previousCreatedAt, winnerCreatedAt int64,
	writeVersion int,
) error {
	var deleted bool
	if err := tx.QueryRow(ctx, `SELECT relay_intel_deleted($1, 3, '', $2, $3)`, author, previousID, previousCreatedAt).Scan(&deleted); err != nil {
		return err
	}
	if deleted {
		return nil
	}
	var raw json.RawMessage
	if err := tx.QueryRow(ctx, `SELECT raw_json FROM events WHERE id = $1`, previousID).Scan(&raw); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return fmt.Errorf("read prior contact-list observation: %w", err)
	}
	var payload struct {
		Tags [][]string `json:"tags"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return fmt.Errorf("decode prior contact-list observation: %w", err)
	}
	previous := contactlist.Targets(author, payload.Tags)
	old := make(map[string]bool, len(previous))
	for _, p := range previous {
		old[p] = true
	}
	gained := make([]string, 0)
	for _, p := range contacts {
		if !old[p] {
			gained = append(gained, p)
		}
		delete(old, p)
	}
	lost := make([]string, 0, len(old))
	for _, p := range previous {
		if old[p] {
			lost = append(lost, p)
		}
	}
	if len(lost) > 0 {
		if _, err := tx.Exec(ctx, `
			INSERT INTO follower_loss_events (followed_pubkey, follower_pubkey, lost_at)
			SELECT followed, $2::text, $3::bigint FROM unnest($1::text[]) AS followed
			ON CONFLICT (followed_pubkey, follower_pubkey) DO UPDATE
			SET lost_at = EXCLUDED.lost_at, created_at = EXCLUDED.created_at
			WHERE EXCLUDED.lost_at > follower_loss_events.lost_at
		`, lost, author, winnerCreatedAt); err != nil {
			return fmt.Errorf("record follower loss events for %s: %w", author, err)
		}
	}
	if len(gained) > 0 {
		if _, err := tx.Exec(ctx, `
			INSERT INTO follower_gain_events (
				followed_pubkey, follower_pubkey, gained_at, derivation_version, source_event_id,
				prior_list_event_id, prior_list_created_at
			)
			SELECT followed, $2::text, $3::bigint, $4::integer, $5::text, $6::text, $7::bigint
			FROM unnest($1::text[]) AS followed
			ON CONFLICT (followed_pubkey, follower_pubkey) DO NOTHING
		`, gained, author, winnerCreatedAt, writeVersion, winnerID, previousID, previousCreatedAt); err != nil {
			return fmt.Errorf("record follower gain events for %s: %w", author, err)
		}
	}
	return nil
}
