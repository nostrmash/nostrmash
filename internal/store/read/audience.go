package read

import (
	"context"
	"fmt"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store/qualification"
)

// The direct-read cap bounds the cost of checking an uncertified target.
const observedAudienceEdgeBudget = 4096

// GetLocalAudience counts the locally projected graph in one statement
// snapshot. Large targets can use independently certified counter baselines.
func (s *Read) GetLocalAudience(ctx context.Context, key string, includeQualified bool) (readmodel.Audience, error) {
	out := readmodel.Audience{Version: readmodel.AudienceVersion}
	if s == nil || s.pool == nil {
		return out, fmt.Errorf("store is not initialized")
	}
	var candidates, count int64
	var known, enrolled bool
	var qualifiedStatus *string
	var qualifiedPolicy *string
	var certifiedCount *int64
	var certifiedAt *time.Time
	observed, qualified := &out.Observed, &out.Qualified
	// PostgreSQL resolves referenced functions when it prepares a statement,
	// even behind a false predicate. Leave schema 173 out of observed-only reads.
	join := `LEFT JOIN LATERAL (
		SELECT NULL::text AS status, NULL::bigint AS follower_count, NULL::bigint AS generation,
			NULL::timestamptz AS electorate_as_of, NULL::timestamptz AS published_at,
			NULL::timestamptz AS expires_at, NULL::text AS policy
	) q ON true`
	if includeQualified {
		join = `LEFT JOIN LATERAL (
          SELECT CASE WHEN q.status='ready' AND
                     (q.policy IS DISTINCT FROM ` + qualification.ScopeSQL + `
                       OR q.policy IS NULL OR q.generation IS NULL
                       OR q.electorate_as_of IS NULL OR q.published_at IS NULL
                       OR q.expires_at IS NULL OR q.electorate_as_of>q.published_at
                       OR q.published_at>statement_timestamp() OR pg_is_in_recovery())
                    THEN 'unavailable' ELSE q.status END AS status,
                 q.follower_count,q.generation,q.electorate_as_of,q.published_at,q.expires_at,q.policy
          FROM read_qualified_follower_count($1,
			o.certified_count IS NOT NULL OR (o.candidates < $2 AND (o.known OR o.valid > 0))) q) q ON true`
	}
	err := s.pool.QueryRow(ctx, `
		WITH certificate AS MATERIALIZED (
			SELECT follower_count, certified_at FROM observed_follower_certificates WHERE pubkey = $1
		), incoming AS (
			SELECT count(*) AS candidates, count(*) FILTER (
				WHERE follower_pubkey <> $1 AND follower_pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
			) AS valid
			FROM (
				SELECT follower_pubkey FROM follower_edges
				WHERE followed_pubkey = $1
				  AND NOT EXISTS (SELECT FROM certificate WHERE follower_count IS NOT NULL)
				ORDER BY follower_pubkey
				LIMIT $2
			) bounded
		), owner AS MATERIALIZED (
			SELECT `+contactEvidenceSourceColumns+`
			FROM (VALUES ($1::text)) source(pubkey)
			`+contactEvidenceSourceJoins+`
		), observed AS MATERIALIZED (
			SELECT incoming.*,
				(SELECT follower_count FROM certificate) AS certified_count,
				(SELECT certified_at FROM certificate) AS certified_at,
				EXISTS (SELECT FROM certificate) AS enrolled,
				EXISTS (SELECT FROM profiles_latest WHERE pubkey = $1)
					OR EXISTS (SELECT FROM contact_lists_latest WHERE pubkey = $1) AS known
			FROM incoming
		)
		SELECT o.candidates, o.valid, o.certified_count, o.certified_at, o.enrolled, o.known,
			statement_timestamp(),
			(SELECT count(DISTINCT tag ->> 1)
			 FROM jsonb_array_elements((SELECT tags FROM owner WHERE source_status = 'ready')) tag
			 WHERE tag ->> 0 = 'p' AND jsonb_typeof(tag -> 1) = 'string'
			   AND tag ->> 1 <> $1 AND (tag ->> 1) COLLATE "C" ~ '^[0-9a-f]{64}$'
			 HAVING EXISTS (SELECT FROM owner WHERE source_status = 'ready')),
			q.status, q.follower_count, q.generation, q.electorate_as_of, q.published_at, q.expires_at, q.policy
		FROM observed o
	`+join, key, observedAudienceEdgeBudget+1).Scan(
		&candidates, &count, &certifiedCount, &certifiedAt, &enrolled, &known, &observed.ObservedAt, &out.Follows,
		&qualifiedStatus, &qualified.Count, &qualified.Generation, &qualified.ObservedAt, &qualified.ComputedAt,
		&qualified.ExpiresAt, &qualifiedPolicy,
	)
	if err != nil {
		return readmodel.Audience{}, fmt.Errorf("read versioned audience: %w", err)
	}
	observed.Policy = "local-valid-projected-edges-v1"
	switch {
	case certifiedCount != nil:
		observed.Status = readmodel.AudienceReady
		observed.Count = certifiedCount
		observed.ComputedAt = certifiedAt
	case candidates > observedAudienceEdgeBudget && enrolled:
		observed.Status = readmodel.AudiencePending
		observed.Reason = "counter_verification"
	case candidates > observedAudienceEdgeBudget:
		observed.Status = readmodel.AudienceUnavailable
		observed.Reason = "edge_budget"
	case count == 0 && !known:
		observed.Status = readmodel.AudienceUnknown
		observed.Reason = "unassessed_target"
	default:
		observed.Status = readmodel.AudienceReady
		observed.Count = &count
		observed.ComputedAt = observed.ObservedAt
	}
	qualified.Status = readmodel.AudienceUnknown
	if qualifiedStatus != nil {
		qualified.Status = readmodel.AudienceStatus(*qualifiedStatus)
	}
	if qualifiedPolicy != nil {
		qualified.Policy = *qualifiedPolicy
	}
	if qualified.Status == readmodel.AudienceReady &&
		(qualified.Count == nil || observed.Count == nil || *qualified.Count > *observed.Count) {
		qualified.Status = readmodel.AudienceUnavailable
		qualified.Reason = "publication_inconsistent"
	}
	if qualified.Status == readmodel.AudienceReady && !time.Now().Before(*qualified.ExpiresAt) {
		qualified.Status = readmodel.AudienceStale
	}
	if qualified.Status != readmodel.AudienceReady {
		qualified.Count = nil
	}
	if qualified.Status == readmodel.AudienceUnknown {
		qualified.Reason = "no_qualification_publication"
	}
	return out, nil
}
