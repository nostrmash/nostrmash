package store

import (
	"context"
	"fmt"
	"strings"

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
	err := s.pool.QueryRow(ctx, `
		SELECT k.pubkey, pps.pubkey IS NOT NULL, COALESCE(pending.requires_public_stats, false),
		       COALESCE(pps.follower_count, 0), COALESCE(pps.following_count, 0),
		       COALESCE(pps.note_count, 0), COALESCE(pps.reply_count, 0),
		       pps.recent_activity_at, COALESCE(pps.long_form_note_count, 0),
		       COALESCE(pps.media_count, 0), COALESCE(pps.zap_received_count, 0),
		       COALESCE(pps.sats_zapped, 0), COALESCE(pps.content_zap_count, 0),
		       pps.time_joined
		FROM (VALUES ($1::text)) k(pubkey)
		LEFT JOIN profile_public_stats pps USING (pubkey)
		LEFT JOIN pending_profile_stats_recomputes pending USING (pubkey)
	`, pubkey).Scan(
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
		&timeJoined,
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
	out.RecentActivityAt = recentActivityAt
	out.TimeJoined = timeJoined
	return out, nil
}
