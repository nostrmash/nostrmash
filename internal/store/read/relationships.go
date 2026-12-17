package read

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// The tag cap is a read budget for retained events. Current ingestion also
// bounds event bytes. Legacy JSON that exceeds this read budget is unknown.
const contactEvidenceSourceColumns = `
	winner.id AS event_id, winner.created_at, e.first_seen_at, e.raw_json -> 'tags' AS tags, c.contacts_json,
	CASE
` + contactEvidenceWinnerChecks + `
		WHEN jsonb_typeof(e.raw_json -> 'tags') IS DISTINCT FROM 'array' THEN 'raw_contact_list_missing'
		WHEN jsonb_array_length(e.raw_json -> 'tags') > 32768 THEN 'verification_over_budget'
` + contactEvidenceProjectionChecks + `
		ELSE 'ready'
	END AS source_status
`

const contactEvidenceWinnerChecks = `
		WHEN winner.verification_over_budget THEN 'verification_over_budget'
		WHEN r.event_id IS NOT NULL AND relay_intel_deleted(source.pubkey, 3, '', r.event_id, r.created_at)
		  THEN 'deleted_winner'
		WHEN winner.id IS NULL AND (r.event_id IS NOT NULL OR c.event_id IS NOT NULL) THEN 'raw_contact_list_missing'
		WHEN winner.id IS NULL AND winner.has_history THEN 'deleted_winner'
		WHEN winner.id IS NULL THEN 'missing_contact_list'
		WHEN r.event_id IS NULL OR winner.created_at > r.created_at
		  OR (winner.created_at = r.created_at AND winner.id < r.event_id)
		  THEN 'accepted_winner_ahead'
		WHEN r.event_id <> winner.id OR r.created_at <> winner.created_at THEN 'winner_conflict'
		WHEN c.event_id IS NULL THEN 'projection_pending'
		WHEN c.event_id <> winner.id OR c.created_at <> winner.created_at THEN 'winner_conflict'
`

const contactEvidenceProjectionChecks = `
		WHEN jsonb_typeof(c.contacts_json) IS DISTINCT FROM 'array' THEN 'projection_inconsistent'
		WHEN jsonb_array_length(c.contacts_json) > 32768 THEN 'verification_over_budget'
`

const contactEvidenceSourceJoins = nostr.NewestAcceptedContactListSQL + `
	LEFT JOIN replaceable_state r ON r.pubkey = source.pubkey AND r.kind = 3 AND r.d_tag = ''
	LEFT JOIN contact_lists_latest c ON c.pubkey = source.pubkey
	LEFT JOIN events e ON e.id = winner.id
`

type contactEvidenceReader interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// ReadFollowEvidence reads the newest accepted list, its projected winner and
// the directed edges in the same statement snapshot.
func (s *Read) ReadFollowEvidence(ctx context.Context, pairs []readmodel.FollowPair) ([]readmodel.FollowEvidence, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	return readFollowEvidence(ctx, s.pool, pairs)
}

func readFollowEvidence(ctx context.Context, db contactEvidenceReader, pairs []readmodel.FollowPair) ([]readmodel.FollowEvidence, error) {
	if len(pairs) > readmodel.MaxFollowEvidencePairs {
		return nil, fmt.Errorf("too many directed pairs for relationship evidence")
	}
	followers, followed := make([]string, len(pairs)), make([]string, len(pairs))
	for i, pair := range pairs {
		followers[i], followed[i] = pair.FollowerPubkey, pair.FollowedPubkey
	}
	rows, err := db.Query(ctx, `
		WITH pairs AS MATERIALIZED (
			SELECT * FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS p(follower, followed, ord)
		), sources AS MATERIALIZED (
			SELECT source.pubkey, source.targets, `+contactEvidenceSourceColumns+`
			FROM (
				SELECT follower AS pubkey, array_agg(followed) AS targets
				FROM pairs GROUP BY follower
			) source
			`+contactEvidenceSourceJoins+`
		), evidence AS MATERIALIZED (
			SELECT pubkey, event_id, created_at, first_seen_at, source_status,
			       CASE WHEN source_status = 'ready' THEN ARRAY(
			           SELECT DISTINCT tag ->> 1 FROM jsonb_array_elements(tags) AS tag
			           WHERE tag ->> 0 = 'p' AND jsonb_typeof(tag -> 1) = 'string' AND tag ->> 1 = ANY(targets)
			       ) END AS signed_targets,
			       CASE WHEN source_status = 'ready' THEN ARRAY(
			           SELECT DISTINCT item #>> '{}' FROM jsonb_array_elements(contacts_json) AS item
			           WHERE jsonb_typeof(item) = 'string' AND item #>> '{}' = ANY(targets)
			       ) END AS projected_targets
			FROM sources
		)
		SELECT p.follower, p.followed, s.event_id, s.created_at, s.first_seen_at,
		       CASE
		           WHEN s.source_status <> 'ready' THEN s.source_status
		           WHEN (p.followed = ANY(s.signed_targets)) IS DISTINCT FROM (p.followed = ANY(s.projected_targets))
		             OR (p.followed = ANY(s.signed_targets)) IS DISTINCT FROM (fe.source_event_id IS NOT NULL)
		             OR (fe.source_event_id IS NOT NULL
		                 AND (fe.source_event_id <> s.event_id OR fe.contact_list_created_at <> s.created_at))
		             THEN 'projection_inconsistent'
		           WHEN p.followed = ANY(s.signed_targets) THEN 'present'
		           ELSE 'absent'
		       END
		FROM pairs p
		JOIN evidence s ON s.pubkey = p.follower
		LEFT JOIN follower_edges fe ON fe.followed_pubkey = p.followed AND fe.follower_pubkey = p.follower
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
