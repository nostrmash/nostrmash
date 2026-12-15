package read

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/model"
)

func (s *Read) GetAuthorRelayFootprint(
	ctx context.Context,
	pubkey string,
	topRelayLimit int,
) (AuthorRelayFootprintProjection, error) {
	out := AuthorRelayFootprintProjection{}
	if s == nil || s.pool == nil {
		return out, fmt.Errorf("store is not initialized")
	}
	pubkey = strings.TrimSpace(pubkey)
	if pubkey == "" {
		return out, fmt.Errorf("pubkey is required")
	}
	if topRelayLimit <= 0 {
		topRelayLimit = 8
	}
	if topRelayLimit > 20 {
		topRelayLimit = 20
	}
	out.Pubkey = pubkey
	// Group compact relay IDs through the author index. Resolve URLs after
	// grouping so exact aliases and lexical tie ordering remain visible.
	if err := s.pool.QueryRow(ctx, `
		SELECT count(DISTINCT relay_id), count(DISTINCT event_id)
		FROM event_relay_sightings
		WHERE pubkey = $1
		  AND relay_id <> coalesce((SELECT relay_id FROM event_relay_urls WHERE relay_url = $2), 0)
	`, pubkey, model.FallbackRelayURL).Scan(&out.RelayCount, &out.SeenOnEventCount); err != nil {
		return out, fmt.Errorf("get author relay footprint counts: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT u.relay_url, counts.event_count
		FROM (
			SELECT relay_id, count(*) AS event_count
			FROM event_relay_sightings
			WHERE pubkey = $1
			GROUP BY relay_id
		) counts JOIN event_relay_urls u USING (relay_id)
		WHERE u.relay_url <> $2
		ORDER BY counts.event_count DESC, u.relay_url ASC
		LIMIT $3
	`, pubkey, model.FallbackRelayURL, topRelayLimit)
	if err != nil {
		return out, fmt.Errorf("get author relay footprint top relays: %w", err)
	}
	defer rows.Close()

	out.TopRelays = make([]RelayUsageSummary, 0, topRelayLimit)
	for rows.Next() {
		var row RelayUsageSummary
		if err := rows.Scan(&row.RelayURL, &row.EventCount); err != nil {
			return out, fmt.Errorf("scan author relay footprint row: %w", err)
		}
		row.UniqueAuthors = 1
		out.TopRelays = append(out.TopRelays, row)
	}
	if err := rows.Err(); err != nil {
		return out, fmt.Errorf("read author relay footprint rows: %w", err)
	}
	return out, nil
}

func (s *Read) GetAuthorMediaMixStats(
	ctx context.Context,
	pubkey string,
	windowDays int,
) (AuthorMediaMixStatsProjection, error) {
	out := AuthorMediaMixStatsProjection{}
	if s == nil || s.pool == nil {
		return out, fmt.Errorf("store is not initialized")
	}
	pubkey = strings.TrimSpace(pubkey)
	if pubkey == "" {
		return out, fmt.Errorf("pubkey is required")
	}

	err := s.pool.QueryRow(ctx, `
		SELECT
			pubkey,
			window_days,
			total_posts,
			with_image_count,
			with_video_count,
			with_link_count,
			with_article_count,
			text_only_count,
			total_attachment_count
		FROM author_media_mix_stats
		WHERE pubkey = $1
		  AND window_days = $2
	`, pubkey, windowDays).Scan(
		&out.Pubkey,
		&out.WindowDays,
		&out.TotalPosts,
		&out.WithImageCount,
		&out.WithVideoCount,
		&out.WithLinkCount,
		&out.WithArticleCount,
		&out.TextOnlyCount,
		&out.TotalAttachmentCount,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			out.Pubkey = pubkey
			out.WindowDays = windowDays
			return out, nil
		}
		return out, fmt.Errorf("get author media mix stats: %w", err)
	}
	return out, nil
}
