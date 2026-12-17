package read

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// RevalidateFollowWitnesses checks server-owned evidence from the original
// signed-list read. Each source ID and verdict must come from trusted state.
func (s *Read) RevalidateFollowWitnesses(ctx context.Context, witnesses []readmodel.FollowWitness) (readmodel.FollowWitnessValidation, error) {
	if s == nil || s.pool == nil {
		return readmodel.FollowWitnessValidation{}, fmt.Errorf("store is not initialized")
	}
	return verifyRelationshipWitnesses(ctx, s.pool, witnesses)
}

func verifyRelationshipWitnesses(ctx context.Context, db contactEvidenceReader, witnesses []readmodel.FollowWitness) (readmodel.FollowWitnessValidation, error) {
	return verifyRelationshipWitnessesForGraph(ctx, db, witnesses, false)
}

func verifyRelationshipWitnessesForGraph(ctx context.Context, db contactEvidenceReader, witnesses []readmodel.FollowWitness, binaryShadow bool) (readmodel.FollowWitnessValidation, error) {
	if len(witnesses) < 1 || len(witnesses) > readmodel.MaxFollowWitnesses {
		return readmodel.FollowWitnessValidation{}, fmt.Errorf("witness count must be between 1 and %d", readmodel.MaxFollowWitnesses)
	}
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	followers, followed := make([]string, len(witnesses)), make([]string, len(witnesses))
	events, expected := make([]string, len(witnesses)), make([]bool, len(witnesses))
	for i, w := range witnesses {
		followers[i], followed[i], events[i], expected[i] = w.FollowerPubkey, w.FollowedPubkey, w.SourceEventID, w.Status == "present"
		if binaryShadow {
			_, followerOK := binaryGraphArgument(followers[i])
			_, followedOK := binaryGraphArgument(followed[i])
			binaryShadow = followerOK && followedOK
		}
	}
	// The requested width changes join plans materially. A cached generic
	// plan estimates only a handful of input rows, then can cross nested
	// scans of witness sets when finalizing thousands of pairs.
	sql := witnessVerificationSQL
	if binaryShadow {
		sql = binaryWitnessVerificationSQL
	}
	rows, err := db.Query(ctx, sql, pgx.QueryExecModeExec, followers, followed, events, expected)
	if err != nil {
		return readmodel.FollowWitnessValidation{}, fmt.Errorf("verify relationship witnesses: %w", err)
	}
	defer rows.Close()
	if !rows.Next() {
		return readmodel.FollowWitnessValidation{}, fmt.Errorf("witness verification did not return its result: %v", rows.Err())
	}
	var result readmodel.FollowWitnessValidation
	var positions []int64
	var reasons []string
	if err := rows.Scan(&result.Checked, &result.AsOf, &positions, &reasons); err != nil {
		return readmodel.FollowWitnessValidation{}, err
	}
	if result.Checked != len(witnesses) || len(positions) != len(reasons) || rows.Next() {
		return readmodel.FollowWitnessValidation{}, fmt.Errorf("witness verification returned incomplete or inconsistent evidence")
	}
	if err := rows.Err(); err != nil {
		return readmodel.FollowWitnessValidation{}, err
	}
	result.Mismatches = make([]readmodel.FollowWitnessMismatch, len(positions))
	for i, pos := range positions {
		result.Mismatches[i] = readmodel.FollowWitnessMismatch{Index: int(pos) - 1, Reason: reasons[i]}
	}
	return result, nil
}

// Exact signed membership was already checked under each immutable event ID.
// Recheck the latest accepted ID and timestamps, the projection coordinate and
// the requested pair's projected membership and edge provenance. The forward
// and inverse checks use the same statement snapshot and compare both states.
const witnessVerificationPrefix = `
	WITH witnesses AS MATERIALIZED (
		SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::bool[])
			WITH ORDINALITY AS w(follower, followed, event_id, expected, ord)
	), sources AS MATERIALIZED (
		SELECT source.pubkey, winner.id AS event_id, winner.created_at, c.contacts_json,
		       CASE
		` + contactEvidenceWinnerChecks + `
		       WHEN jsonb_typeof(e.raw_json -> 'tags') IS DISTINCT FROM 'array' THEN 'raw_contact_list_missing'
		` + contactEvidenceProjectionChecks + `
		       ELSE 'ready' END AS source_status
		FROM (SELECT DISTINCT follower AS pubkey FROM witnesses) source
		` + contactEvidenceSourceJoins + `
	), requested AS MATERIALIZED (
		SELECT follower, event_id, array_agg(followed) AS targets
		FROM witnesses GROUP BY follower, event_id
	), comparable AS MATERIALIZED (
		SELECT s.pubkey, s.contacts_json, w.targets
		FROM requested w JOIN sources s ON s.pubkey=w.follower AND s.source_status='ready' AND s.event_id=w.event_id
	), projected AS MATERIALIZED (
		SELECT source.pubkey, ARRAY(
			SELECT DISTINCT item #>> '{}'
			FROM jsonb_array_elements(source.contacts_json) item
			WHERE jsonb_typeof(item)='string' AND item #>> '{}' = ANY(source.targets)
		) AS followed
		FROM comparable source
	), checks AS MATERIALIZED (
		SELECT w.ord, CASE
		    WHEN s.event_id IS NOT NULL AND s.event_id <> w.event_id AND s.source_status <> 'verification_over_budget' THEN 'source_changed'
		    WHEN s.source_status <> 'ready' THEN s.source_status
		    WHEN (w.followed = ANY(p.followed)) IS DISTINCT FROM w.expected
		      OR (fe.source_event_id IS NOT NULL) IS DISTINCT FROM w.expected
		      OR (fe.source_event_id IS NOT NULL AND (fe.source_event_id <> w.event_id
		          OR fe.contact_list_created_at <> s.created_at)) THEN 'projection_inconsistent'
		END AS reason
		FROM witnesses w
		JOIN sources s ON s.pubkey=w.follower
		LEFT JOIN projected p ON p.pubkey=w.follower
		LEFT JOIN LATERAL (
`

const witnessVerificationLegacyEdge = `
			SELECT source_event_id, contact_list_created_at FROM follower_edges
			WHERE followed_pubkey=w.followed AND follower_pubkey=w.follower
			LIMIT 1
`

const witnessVerificationBinaryEdge = `
			SELECT encode(source,'hex') AS source_event_id, contact_list_created_at FROM follower_edges_binary
			WHERE followed=decode(w.followed,'hex') AND follower=decode(w.follower,'hex')
			LIMIT 1
`

const witnessVerificationSuffix = `
		) fe ON s.source_status='ready' AND s.event_id=w.event_id
	)
	SELECT count(*), statement_timestamp(), array_agg(ord ORDER BY ord) FILTER (WHERE reason IS NOT NULL),
	       array_agg(reason ORDER BY ord) FILTER (WHERE reason IS NOT NULL)
	FROM checks
`

const witnessVerificationSQL = witnessVerificationPrefix + witnessVerificationLegacyEdge + witnessVerificationSuffix
const binaryWitnessVerificationSQL = witnessVerificationPrefix + witnessVerificationBinaryEdge + witnessVerificationSuffix
