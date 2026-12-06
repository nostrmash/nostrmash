package api

import (
	"context"
	"encoding/json"
)

// Omitted sections use their standalone endpoint. A JSON null identity means
// the projection was read successfully and no identity exists.
type profileDisplay struct {
	Status     json.RawMessage `json:"status,omitempty"`
	Badges     json.RawMessage `json:"badges,omitempty"`
	Identity   json.RawMessage `json:"identity,omitempty"`
	Engagement json.RawMessage `json:"engagement,omitempty"`
}

func (h Handlers) profileDisplay(ctx context.Context, pubkey string) *profileDisplay {
	if h.pool == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, profileSummaryEnrichmentTimeout)
	defer cancel()
	var display profileDisplay
	// Read just the fields rendered on every profile tab. The analytics detail
	// endpoint also computes relay, language, graph and repost breakdowns.
	err := h.pool.QueryRow(ctx, `
		WITH active AS (
			SELECT d_tag, content, link, expires_at FROM user_status_latest
			WHERE pubkey = $1 AND (expires_at IS NULL OR expires_at > EXTRACT(EPOCH FROM now())::bigint)
		), awards AS (
			SELECT definition_address AS address, awarded_at FROM badge_awards
			WHERE recipient = $1 ORDER BY awarded_at DESC LIMIT 25
		)
		SELECT
			(SELECT CASE WHEN count(*) <= 1 THEN jsonb_build_object('statuses', COALESCE(jsonb_agg(a), '[]')) END FROM (SELECT * FROM active LIMIT 2) a),
			(SELECT CASE WHEN count(*) <= 24 THEN jsonb_build_object(
				'awards', COALESCE(jsonb_agg(a ORDER BY awarded_at DESC), '[]'),
				'accepted', COALESCE((SELECT accepted FROM profile_badges_latest WHERE pubkey = $1), '[]')
			) END FROM awards a),
			COALESCE((SELECT jsonb_build_object(
				'nip05', f.nip05, 'nip05_domain', f.nip05_domain, 'nip05_status', COALESCE(v.status, ''),
				'nip05_verified', COALESCE(v.status = 'verified', false), 'lud16', f.lud16,
				'lud16_domain', f.lud16_domain, 'website_domain', f.website_domain,
				'completeness_score', f.completeness_score, 'active_statuses', (SELECT count(*) FROM active),
				'accepts_nutzaps', EXISTS (SELECT 1 FROM nutzap_info_latest WHERE pubkey = $1)
			) FROM profile_fields f LEFT JOIN nip05_verifications v ON v.pubkey = f.pubkey
			WHERE f.pubkey = $1), 'null'::jsonb),
			(SELECT jsonb_build_object('windows', COALESCE(jsonb_agg(jsonb_build_object(
				'window', window_days::text || 'd', 'engagement_rate_per_post', engagement_received::float8 / NULLIF(post_count,0)
			) ORDER BY window_days), '[]')) FROM author_engagement_stats
				WHERE pubkey = $1 AND post_count > 0 AND engagement_received <> 0)
	`, pubkey).Scan(&display.Status, &display.Badges, &display.Identity, &display.Engagement)
	if err != nil {
		return nil
	}
	// Unusually large sections can still be fetched and rendered individually.
	for _, section := range []*json.RawMessage{&display.Status, &display.Badges, &display.Identity} {
		if len(*section) > 16*1024 {
			*section = nil
		}
	}
	return &display
}
