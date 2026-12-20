package store

import (
	"context"
	"fmt"
	"strings"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// GetProfilePublicStatsByPubkey fetches projected public profile counters.
func (s *PostgresStore) GetProfilePublicStatsByPubkey(ctx context.Context, pubkey string) (ProfilePublicStatsProjection, error) {
	out := ProfilePublicStatsProjection{}
	if s == nil || s.pool == nil {
		return out, fmt.Errorf("store is not initialized")
	}
	pubkey = strings.TrimSpace(pubkey)
	if pubkey == "" {
		return out, fmt.Errorf("pubkey is required")
	}

	var recentActivityAt *int64
	var timeJoined *int64
	var exists, pending bool
	// Include the authority check in the counter snapshot. Legacy readers
	// still work against a schema without lifecycle state.
	serving, _ := lifecycle.ServingFromContext(ctx)
	authority := "true"
	args := []any{pubkey}
	if serving.Generation > 0 {
		authority = "EXISTS (SELECT 1 FROM lifecycle_policy_state WHERE singleton AND active_generation=$2 AND active_digest=$3)"
		args = append(args, serving.Generation, serving.Digest)
	}
	var current bool
	err := s.pool.QueryRow(ctx, `
		SELECT k.pubkey, pps.pubkey IS NOT NULL, COALESCE(pending.requires_public_stats, false),
		       COALESCE(pps.follower_count, 0), COALESCE(pps.following_count, 0),
		       COALESCE(pps.note_count, 0), COALESCE(pps.reply_count, 0),
		       pps.recent_activity_at, COALESCE(pps.long_form_note_count, 0),
		       COALESCE(pps.media_count, 0), COALESCE(pps.zap_received_count, 0),
		       COALESCE(pps.sats_zapped, 0), COALESCE(pps.content_zap_count, 0),
		       pps.time_joined, `+authority+`
		FROM (VALUES ($1::text)) k(pubkey)
		LEFT JOIN profile_public_stats pps USING (pubkey)
		LEFT JOIN pending_profile_stats_recomputes pending USING (pubkey)
	`, args...).Scan(
		&out.Pubkey, &exists, &pending,
		&out.FollowerCount,
		&out.FollowingCount,
		&out.NoteCount,
		&out.ReplyCount,
		&recentActivityAt,
		&out.LongFormNoteCount,
		&out.MediaCount,
		&out.ZapReceivedCount,
		&out.SatsZapped,
		&out.ContentZapCount,
		&timeJoined, &current,
	)
	if err != nil {
		return out, fmt.Errorf("get profile public stats by pubkey: %w", err)
	}
	switch {
	case pending:
		out.Availability = readmodel.ProfileStatsPending
	case exists:
		out.Availability = readmodel.ProfileStatsReady
	default:
		out.Availability = readmodel.ProfileStatsUnknown
	}
	if serving.Generation > 0 {
		if !current {
			return ProfilePublicStatsProjection{}, ErrLifecycleGeneration
		}
		coverage := &readmodel.GraphCoverage{Version: 1, ScopeID: "local-projected-incoming-v1/" + serving.Digest,
			MeasurementGeneration: serving.Generation, Direction: "incoming", Continuity: "break",
			Measurement: "unavailable", Coverage: "unknown"}
		if out.Availability == readmodel.ProfileStatsReady {
			coverage.Measurement = "observed_subset"
			coverage.Coverage = "partial"
		}
		out.GraphCoverage = coverage
	}
	out.RecentActivityAt = recentActivityAt
	out.TimeJoined = timeJoined
	return out, nil
}
