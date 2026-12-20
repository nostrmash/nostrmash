package read

import (
	"context"
	"fmt"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// FindVerifiedNIP05Profile resolves an indexed exact claim to a unique current
// local proof. Duplicate claims are bounded before verification lookup.
func (s *Read) FindVerifiedNIP05Profile(ctx context.Context, address string) (readmodel.ProfileProjection, error) {
	var profile readmodel.ProfileProjection
	var outcome string
	err := s.pool.QueryRow(ctx, `
		WITH claims AS MATERIALIZED (
			SELECT pubkey FROM profiles_latest WHERE lower(btrim(nip05))=$1 LIMIT 33
		), verified AS MATERIALIZED (
			SELECT c.pubkey
			FROM claims c
			JOIN nip05_verifications v ON v.pubkey=c.pubkey AND v.nip05=$1
			WHERE v.status='verified' AND v.checked_at <= now() AND v.next_check_at > now()
		), decision AS (
			SELECT min(pubkey) AS pubkey,
			       CASE WHEN (SELECT count(*) FROM claims) = 33 THEN 'over_budget'
			            WHEN count(*) > 1 THEN 'conflicting'
			            WHEN count(*) = 0 THEN 'missing'
			            ELSE 'verified' END AS outcome
			FROM verified
		)
		SELECT CASE WHEN d.outcome = 'verified' AND (
		               lower(btrim(p.profile_json ->> 'nip05')) IS DISTINCT FROM $1
		               OR relay_intel_deleted(p.pubkey,0,'',p.metadata_event_id,p.metadata_created_at)
		               OR NOT EXISTS (SELECT 1 FROM events e WHERE e.id=p.metadata_event_id AND e.pubkey=p.pubkey
		                              AND e.kind=0 AND e.created_at=p.metadata_created_at)
		               OR EXISTS (SELECT 1 FROM events e WHERE e.pubkey=p.pubkey AND e.kind=0 AND e.created_at > p.metadata_created_at)
		               OR EXISTS (SELECT 1 FROM events e WHERE e.pubkey=p.pubkey AND e.kind=0
		                          AND e.created_at=p.metadata_created_at AND e.id < p.metadata_event_id)
		            ) THEN 'projection_pending' ELSE d.outcome END,
		       coalesce(p.pubkey,''), coalesce(p.metadata_event_id,''), coalesce(p.metadata_created_at,0),
		       coalesce(p.profile_json,'{}'::jsonb)
		FROM decision d LEFT JOIN profiles_latest p ON p.pubkey=d.pubkey AND d.outcome='verified'
	`, address).Scan(&outcome, &profile.Pubkey, &profile.MetadataEventID, &profile.MetadataCreatedAt, &profile.ProfileJSON)
	if err != nil {
		return readmodel.ProfileProjection{}, fmt.Errorf("read verified NIP-05 profile: %w", err)
	}
	switch outcome {
	case "verified":
		return profile, nil
	case "missing":
		return readmodel.ProfileProjection{}, readmodel.ErrNotFound
	default:
		return readmodel.ProfileProjection{}, fmt.Errorf("verified NIP-05 lookup: %s", outcome)
	}
}
