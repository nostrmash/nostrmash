package read

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// GetFollowersByPubkey returns follower edges derived from latest kind:3 contact lists.
func (s *Read) GetFollowersByPubkey(ctx context.Context, targetPubkey string, limit int) ([]json.RawMessage, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	targetPubkey = strings.TrimSpace(targetPubkey)
	if targetPubkey == "" {
		return nil, fmt.Errorf("target pubkey is required")
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `
		SELECT json_build_object(
			'follower_pubkey', follower_pubkey,
			'source_event_id', source_event_id,
			'contact_list_created_at', contact_list_created_at
		)::text
		FROM follower_edges
		WHERE followed_pubkey = $1
		ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey ASC
		LIMIT $2
	`, targetPubkey, limit)
	if err != nil {
		return nil, fmt.Errorf("get followers by pubkey: %w", err)
	}
	defer rows.Close()
	out := make([]json.RawMessage, 0, limit)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan followers row: %w", err)
		}
		out = append(out, json.RawMessage(raw))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read followers rows: %w", err)
	}
	return out, nil
}

// ListFollowersByAudience returns the followers with the largest audiences.
// The Primal iOS followers screen sends no limit and sorts the whole response
// by follower count, so the page has to be the global top rather than the
// newest contact lists.
func (s *Read) ListFollowersByAudience(ctx context.Context, targetPubkey string, limit int) ([]readmodel.ProfileFollowerCount, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	targetPubkey = strings.ToLower(strings.TrimSpace(targetPubkey))
	if targetPubkey == "" {
		return nil, fmt.Errorf("target pubkey is required")
	}
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	rows, err := s.pool.Query(ctx, `
		SELECT fe.follower_pubkey, COALESCE(s.follower_count, 0)
		FROM follower_edges fe
		LEFT JOIN profile_public_stats s ON s.pubkey = fe.follower_pubkey
		WHERE fe.followed_pubkey = $1
		ORDER BY COALESCE(s.follower_count, 0) DESC, fe.follower_pubkey ASC
		LIMIT $2
	`, targetPubkey, limit)
	if err != nil {
		return nil, fmt.Errorf("list followers by audience: %w", err)
	}
	defer rows.Close()
	out := make([]readmodel.ProfileFollowerCount, 0, limit)
	for rows.Next() {
		var row readmodel.ProfileFollowerCount
		if err := rows.Scan(&row.Pubkey, &row.FollowerCount); err != nil {
			return nil, fmt.Errorf("scan follower audience: %w", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read follower audience: %w", err)
	}
	return out, nil
}

// ListProfileFollowedBy returns people the viewer follows who also follow the
// viewed account, largest audience first. The profile header asks for a
// handful and renders "Followed by" from that response.
func (s *Read) ListProfileFollowedBy(ctx context.Context, viewedPubkey string, viewerPubkey string, limit int) ([]readmodel.ProfileFollowerCount, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	viewedPubkey = strings.ToLower(strings.TrimSpace(viewedPubkey))
	viewerPubkey = strings.ToLower(strings.TrimSpace(viewerPubkey))
	if viewedPubkey == "" || viewerPubkey == "" {
		return nil, fmt.Errorf("viewed and viewer pubkeys are required")
	}
	if limit <= 0 {
		limit = 6
	}
	if limit > 20 {
		limit = 20
	}
	rows, err := s.pool.Query(ctx, `
		SELECT mine.followed_pubkey, COALESCE(stats.follower_count, 0)
		FROM follower_edges mine
		INNER JOIN follower_edges follows_viewed
		        ON follows_viewed.followed_pubkey = $1
		       AND follows_viewed.follower_pubkey = mine.followed_pubkey
		LEFT JOIN profile_public_stats stats ON stats.pubkey = mine.followed_pubkey
		WHERE mine.follower_pubkey = $2
		ORDER BY COALESCE(stats.follower_count, 0) DESC, mine.followed_pubkey ASC
		LIMIT $3
	`, viewedPubkey, viewerPubkey, limit)
	if err != nil {
		return nil, fmt.Errorf("list profile followed by: %w", err)
	}
	defer rows.Close()
	out := make([]readmodel.ProfileFollowerCount, 0, limit)
	for rows.Next() {
		var row readmodel.ProfileFollowerCount
		if err := rows.Scan(&row.Pubkey, &row.FollowerCount); err != nil {
			return nil, fmt.Errorf("scan profile followed by: %w", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read profile followed by: %w", err)
	}
	return out, nil
}

func (s *Read) GetHighlightsByEventID(ctx context.Context, eventID string, limit int) ([]json.RawMessage, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return nil, fmt.Errorf("event id is required")
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `
		SELECT e.raw_json::text
		FROM event_tags et
		INNER JOIN events e ON e.id = et.event_id
		WHERE et.tag_name = 'e'
		  AND et.value_index = 0
		  AND et.value = $1
		  AND e.kind = 9802
		ORDER BY e.created_at DESC, e.id DESC
		LIMIT $2
	`, eventID, limit)
	if err != nil {
		return nil, fmt.Errorf("get highlights by event id: %w", err)
	}
	defer rows.Close()
	out := make([]json.RawMessage, 0, limit)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan highlights by event id row: %w", err)
		}
		out = append(out, json.RawMessage(raw))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read highlights by event id rows: %w", err)
	}
	return out, nil
}

func (s *Read) GetHighlightsByATarget(
	ctx context.Context,
	kind int,
	pubkey string,
	identifier string,
	limit int,
) ([]json.RawMessage, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	pubkey = strings.TrimSpace(pubkey)
	identifier = strings.TrimSpace(identifier)
	if kind <= 0 {
		return nil, fmt.Errorf("kind is required")
	}
	if pubkey == "" {
		return nil, fmt.Errorf("pubkey is required")
	}
	if identifier == "" {
		return nil, fmt.Errorf("identifier is required")
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	target := fmt.Sprintf("%d:%s:%s", kind, pubkey, identifier)
	rows, err := s.pool.Query(ctx, `
		SELECT e.raw_json::text
		FROM event_tags et
		INNER JOIN events e ON e.id = et.event_id
		WHERE et.tag_name = 'a'
		  AND et.value_index = 0
		  AND et.value = $1
		  AND e.kind = 9802
		ORDER BY e.created_at DESC, e.id DESC
		LIMIT $2
	`, target, limit)
	if err != nil {
		return nil, fmt.Errorf("get highlights by a target: %w", err)
	}
	defer rows.Close()
	out := make([]json.RawMessage, 0, limit)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan highlights by a target row: %w", err)
		}
		out = append(out, json.RawMessage(raw))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read highlights by a target rows: %w", err)
	}
	return out, nil
}
