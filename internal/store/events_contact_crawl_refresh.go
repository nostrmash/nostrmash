package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

// This caps physical writes to pre-existing relay-role memberships even if
// a historical parser allowed more endpoints.
const crawlRefreshMaxLegacyMemberships = 64

// crawlRefreshPredecessorTx verifies a small projected predecessor while the
// caller holds the author coordinate. A nil previous set signals deferral. A
// verified empty predecessor returns a non-nil empty set.
func crawlRefreshPredecessorTx(ctx context.Context, tx pgx.Tx, event model.Event, tags [][]string) (previous []string, predecessorID string, unchanged bool, err error) {
	// Expiring events already have a separate deletion policy. A scoped
	// refresh may only create obligations for lists with no NIP-40 expiry.
	if nostr.ParseEventAttributes(event.ID, tags).ExpiresAt != nil {
		return nil, "", false, nil
	}
	var predecessorCreated int64
	err = tx.QueryRow(ctx, `
		SELECT event_id, created_at FROM contact_lists_latest WHERE pubkey = $1
	`, event.Pubkey).Scan(&predecessorID, &predecessorCreated)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, "", false, nil
	}
	if err != nil {
		return nil, "", false, fmt.Errorf("load crawl refresh predecessor: %w", err)
	}

	same := event.ID == predecessorID
	if !same && (event.CreatedAt < predecessorCreated ||
		(event.CreatedAt == predecessorCreated && event.ID > predecessorID)) {
		return nil, "", false, nil
	}
	state, err := checkContactCrawlWinner(ctx, tx, event.Pubkey, predecessorID)
	if err != nil || state != "current" {
		return nil, "", false, err
	}

	// A distinct signed target consumes at least 64 bytes on wire.
	// Probe one sentinel beyond what a transport-sized predecessor can
	// represent, independently of the size of the replacement.
	const remaining = jobs.ContactCrawlImportMaxBytes / 64
	rows, err := tx.Query(ctx, `
		SELECT followed_pubkey, source_event_id, contact_list_created_at
		FROM follower_edges WHERE follower_pubkey = $1
		ORDER BY followed_pubkey LIMIT $2
	`, event.Pubkey, remaining+1)
	if err != nil {
		return nil, "", false, fmt.Errorf("probe crawl refresh predecessor edges: %w", err)
	}
	defer rows.Close()
	previous = make([]string, 0, remaining)
	for rows.Next() {
		var target, source string
		var created int64
		if err := rows.Scan(&target, &source, &created); err != nil {
			return nil, "", false, fmt.Errorf("scan crawl refresh predecessor edge: %w", err)
		}
		if len(previous) == remaining || source != predecessorID || created != predecessorCreated {
			return nil, "", false, nil
		}
		previous = append(previous, target)
	}
	if err := rows.Err(); err != nil {
		return nil, "", false, fmt.Errorf("read crawl refresh predecessor edges: %w", err)
	}
	rows.Close()

	// A role projection can replace both read and write memberships for
	// each legacy endpoint. Decline a larger pre-existing membership set
	// or a candidate covered by a local tombstone or moderation state.
	var deferCandidate bool
	err = tx.QueryRow(ctx, `
		SELECT relay_intel_deleted($1, 3, '', $2, $3)
		   OR EXISTS (SELECT 1 FROM spam_accounts WHERE pubkey = $1)
		   OR EXISTS (
		       SELECT 1 FROM relay_role_memberships
		       WHERE pubkey = $1 AND source_kind = 3 AND d_tag = ''
		       OFFSET $4 LIMIT 1
		   )
	`, event.Pubkey, event.ID, event.CreatedAt, crawlRefreshMaxLegacyMemberships).Scan(&deferCandidate)
	if err != nil || deferCandidate {
		return nil, "", false, err
	}

	// A historical bridged-event purge can lock a predecessor before it
	// learns about the scoped queue marker. Hold the FK key-share until
	// replacement and marking commit so that purge's fresh check is final.
	var raw, projection []byte
	err = tx.QueryRow(ctx, `
		SELECT CASE WHEN octet_length(e.raw_json::text) <= $3 THEN e.raw_json END,
		       CASE WHEN octet_length(c.contacts_json::text) <= $3 THEN c.contacts_json END
		FROM contact_lists_latest c JOIN events e ON e.id = c.event_id
		WHERE c.pubkey = $1 AND c.event_id = $2
		  AND NOT EXISTS (SELECT 1 FROM event_attributes a WHERE a.event_id=e.id AND a.expires_at IS NOT NULL)
		FOR KEY SHARE OF e
	`, event.Pubkey, predecessorID, 2*jobs.ContactCrawlImportMaxBytes).Scan(&raw, &projection)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, "", false, nil
	}
	if err != nil {
		return nil, "", false, fmt.Errorf("load bounded refresh evidence: %w", err)
	}
	var compact bytes.Buffer
	if json.Compact(&compact, raw) != nil {
		return nil, "", false, nil
	}
	proof := nostr.ValidateContactList(compact.Bytes(), nostr.Options{})
	var projected []string
	if !proof.Valid() || proof.Event.Kind != 3 || proof.Event.ID != predecessorID ||
		proof.Event.Pubkey != event.Pubkey || proof.Event.CreatedAt != predecessorCreated ||
		nostr.ParseEventAttributes(proof.Event.ID, proof.Event.Tags).ExpiresAt != nil ||
		!slices.Equal(contactlist.Targets(event.Pubkey, proof.Event.Tags), previous) ||
		len(projection) == 0 || json.Unmarshal(projection, &projected) != nil ||
		!slices.Equal(projected, previous) {
		return nil, "", false, nil
	}
	return previous, predecessorID, same, nil
}
