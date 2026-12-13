package read

import (
	"context"
	"fmt"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// ReadFollowEvidence reads the canonical coordinate, projected list and
// directed pair in one statement snapshot. An indexed relationship may be
// missing where the signed winner or its projection is not available.
func (s *Read) ReadFollowEvidence(ctx context.Context, pairs []readmodel.FollowPair) ([]readmodel.FollowEvidence, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	followers, followed := make([]string, len(pairs)), make([]string, len(pairs))
	for i, pair := range pairs {
		followers[i], followed[i] = pair.FollowerPubkey, pair.FollowedPubkey
	}
	rows, err := s.pool.Query(ctx, `
		SELECT p.follower, p.followed, r.event_id, r.created_at, e.first_seen_at,
		       CASE
		           WHEN r.event_id IS NULL AND (c.event_id IS NOT NULL OR fe.source_event_id IS NOT NULL)
		             THEN 'projection_pending'
		           WHEN r.event_id IS NULL THEN 'missing_contact_list'
		           WHEN relay_intel_deleted(p.follower, 3, '', r.event_id, r.created_at) THEN 'deleted_winner'
		           WHEN c.event_id IS DISTINCT FROM r.event_id
		             AND (r.created_at > c.created_at OR (r.created_at = c.created_at AND r.event_id < c.event_id))
		             THEN 'winner_conflict'
		           WHEN c.event_id IS DISTINCT FROM r.event_id OR c.created_at <> r.created_at THEN 'projection_pending'
		           WHEN fe.source_event_id IS NOT NULL THEN
		             CASE
		               WHEN fe.source_event_id = r.event_id AND fe.contact_list_created_at = r.created_at
		                 AND c.contacts_json ? p.followed
		                 AND EXISTS (SELECT 1 FROM jsonb_array_elements(e.raw_json -> 'tags') AS tag WHERE tag ->> 0 = 'p' AND tag ->> 1 = p.followed)
		               THEN 'present'
		               ELSE 'projection_inconsistent'
		             END
		           WHEN c.contacts_json ? p.followed THEN 'projection_inconsistent'
		           ELSE 'absent'
		       END
		FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS p(follower, followed, ord)
		LEFT JOIN replaceable_state r ON r.pubkey = p.follower AND r.kind = 3 AND r.d_tag = ''
		LEFT JOIN contact_lists_latest c ON c.pubkey = p.follower
		LEFT JOIN follower_edges fe ON fe.followed_pubkey = p.followed AND fe.follower_pubkey = p.follower
		LEFT JOIN events e ON e.id = r.event_id
		ORDER BY p.ord
	`, followers, followed)
	if err != nil {
		return nil, fmt.Errorf("read follow evidence: %w", err)
	}
	defer rows.Close()

	result := make([]readmodel.FollowEvidence, 0, len(pairs))
	for rows.Next() {
		var item readmodel.FollowEvidence
		var outcome string
		if err := rows.Scan(&item.FollowerPubkey, &item.FollowedPubkey, &item.SourceEventID, &item.PublishedAt, &item.FirstIndexedAt, &outcome); err != nil {
			return nil, fmt.Errorf("scan follow evidence: %w", err)
		}
		switch outcome {
		case "present", "absent":
			item.Status = outcome
		default:
			item.Status, item.Reason = "unknown", outcome
		}
		result = append(result, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read follow evidence rows: %w", err)
	}
	return result, nil
}
