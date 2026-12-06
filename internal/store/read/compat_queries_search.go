package read

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/languagelabel"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

// SearchEventsByContent returns note-like events filtered by content text.
func (s *Read) SearchEventsByContent(ctx context.Context, query string, limit int) ([]json.RawMessage, error) {
	return s.SearchNotes(ctx, query, "relevant", nil, "", limit, 0)
}

// SearchNotes returns note-like events filtered by content text with minimal sorting/filtering options.
func (s *Read) SearchNotes(
	ctx context.Context,
	query string,
	sort string,
	window *time.Duration,
	language string,
	limit int,
	offset int,
) ([]json.RawMessage, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	query = strings.TrimSpace(query)
	if query == "" {
		return []json.RawMessage{}, nil
	}
	sort = strings.ToLower(strings.TrimSpace(sort))
	if sort == "" {
		sort = "relevant"
	}
	switch sort {
	case "relevant", "latest":
	default:
		return nil, fmt.Errorf("unsupported notes sort: %s", sort)
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	if offset < 0 {
		return nil, fmt.Errorf("offset must be non-negative")
	}
	if offset > 5000 {
		return nil, fmt.Errorf("offset exceeds maximum allowed value")
	}
	language = normalizeLanguageFilter(language)
	if language == invalidLanguageFilter {
		return nil, fmt.Errorf("unsupported notes language filter: %s", strings.TrimSpace(language))
	}
	var windowSeconds any
	if window != nil {
		seconds := int64(window.Seconds())
		if seconds > 0 {
			windowSeconds = seconds
		}
	}
	_, likeNeedle := searchContentNeedles(query)
	rows, err := s.pool.Query(ctx, `
		WITH ranked AS (
			SELECT
				events.raw_json::text AS raw_text,
				events.created_at,
				events.id,
				ts_rank_cd(
					to_tsvector('simple', coalesce(events.content, '')),
					websearch_to_tsquery('simple', $1)
				) AS rank
			FROM events
			LEFT JOIN note_discovery_stats nds ON nds.event_id = events.id
			WHERE NOT events.compact_reply AND events.kind IN (`+nostr.IndexedNoteKindsSQL+`)
			  AND `+nostr.EventStillLiveSQL("events")+`
			  AND ($3::bigint IS NULL OR events.created_at >= (extract(epoch from now())::bigint - $3::bigint))
			  AND (
				$4::text IS NULL OR (
				`+languagelabel.FilterSQL("nds", "$4::text")+`
				)
			  )
			  AND (
				to_tsvector('simple', coalesce(events.content, '')) @@ websearch_to_tsquery('simple', $1)
				OR events.content ILIKE '%' || $7 || '%'
			  )
		)
		SELECT raw_text
		FROM ranked
		ORDER BY
			CASE WHEN $2 = 'relevant' THEN rank END DESC,
			created_at DESC,
			id DESC
		LIMIT $5
		OFFSET $6
	`, query, sort, windowSeconds, nullableLanguageFilter(language), limit, offset, likeNeedle)
	if err != nil {
		return nil, fmt.Errorf("search notes: %w", err)
	}
	defer rows.Close()

	out := make([]json.RawMessage, 0, limit)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan searched event row: %w", err)
		}
		out = append(out, json.RawMessage(raw))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read searched event rows: %w", err)
	}
	return s.EnrichEventsWithCounts(ctx, out)
}

// SearchNotesBefore returns one keyset page of latest-sorted note search
// results: rows matching the query that are strictly older than the
// (beforeCreatedAt, beforeID) pair, ordered by created_at desc, id desc.
// Keyset pagination avoids the deep-OFFSET scans the offset path incurs.
func (s *Read) SearchNotesBefore(
	ctx context.Context,
	query string,
	window *time.Duration,
	language string,
	limit int,
	beforeCreatedAt int64,
	beforeID string,
) ([]json.RawMessage, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	query = strings.TrimSpace(query)
	if query == "" {
		return []json.RawMessage{}, nil
	}
	beforeID = strings.TrimSpace(beforeID)
	if beforeID == "" {
		return s.SearchNotes(ctx, query, "latest", window, language, limit, 0)
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	language = normalizeLanguageFilter(language)
	if language == invalidLanguageFilter {
		return nil, fmt.Errorf("unsupported notes language filter: %s", strings.TrimSpace(language))
	}
	var windowSeconds any
	if window != nil {
		seconds := int64(window.Seconds())
		if seconds > 0 {
			windowSeconds = seconds
		}
	}
	_, likeNeedle := searchContentNeedles(query)
	rows, err := s.pool.Query(ctx, `
		SELECT events.raw_json::text
		FROM events
		LEFT JOIN note_discovery_stats nds ON nds.event_id = events.id
		WHERE NOT events.compact_reply AND events.kind IN (`+nostr.IndexedNoteKindsSQL+`)
		  AND `+nostr.EventStillLiveSQL("events")+`
		  AND (events.created_at, events.id) < ($2::bigint, $3::text)
		  AND ($4::bigint IS NULL OR events.created_at >= (extract(epoch from now())::bigint - $4::bigint))
		  AND (
			$5::text IS NULL OR (
				`+languagelabel.FilterSQL("nds", "$5::text")+`
			)
		  )
		  AND (
			to_tsvector('simple', coalesce(events.content, '')) @@ websearch_to_tsquery('simple', $1)
			OR events.content ILIKE '%' || $7 || '%'
		  )
		ORDER BY events.created_at DESC, events.id DESC
		LIMIT $6
	`, query, beforeCreatedAt, beforeID, windowSeconds, nullableLanguageFilter(language), limit, likeNeedle)
	if err != nil {
		return nil, fmt.Errorf("search notes before cursor: %w", err)
	}
	defer rows.Close()

	out := make([]json.RawMessage, 0, limit)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("scan searched event row: %w", err)
		}
		out = append(out, json.RawMessage(raw))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read searched event rows: %w", err)
	}
	return s.EnrichEventsWithCounts(ctx, out)
}

const invalidLanguageFilter = "__invalid_language_filter__"

func normalizeLanguageFilter(raw string) string {
	value := strings.ToLower(strings.TrimSpace(raw))
	if value == "" {
		return ""
	}
	if code, ok := languagelabel.Canonical(value); ok {
		return code
	}
	if len(value) < 2 || len(value) > 8 {
		return invalidLanguageFilter
	}
	for _, r := range value {
		if r < 'a' || r > 'z' {
			return invalidLanguageFilter
		}
	}
	return value
}

func nullableLanguageFilter(language string) any {
	if language == "" {
		return nil
	}
	return language
}

// SearchProfiles returns latest profile projections matching query.
func (s *Read) SearchProfiles(ctx context.Context, query string, limit int) ([]ProfileProjection, error) {
	return s.SearchProfilesWithOptions(ctx, query, "relevant", limit, 0)
}

// recentProfileMetadataCatchupWindow bounds how far back SearchProfilesWithOptions
// and SuggestProfiles scan events(kind=0) for kind-0 metadata that has not yet
// been projected into profiles_latest. ProjectProfilesLatest runs synchronously
// during ingest, so real-world lag is ~0 (verified empirically: 0 pending rows
// found even with a 24h window against 1.3M+ historical kind=0 events); this
// window exists only to survive a transient derivation backlog.
//
// Widening it makes the scan proportionally more expensive: it drives a
// nested-loop join against profiles_latest keyed off idx_events_kind_created,
// so cost scales with kind-0 events in the window, not with total table size.
// Before this bound existed, the scan covered ALL-TIME kind=0 events on every
// single profile search/suggest call (a full scan+sort of 1.3M+ rows), which
// could exceed statement_timeout outright and was the dominant contributor to
// NostrMashSearchLatencyHigh once Meilisearch was slow enough to trigger this
// Postgres fallback. Keep this generous relative to actual need (6h vs a
// real-world lag of ~0) rather than shaving it to the minimum.
const recentProfileMetadataCatchupWindow = 6 * time.Hour

// SearchProfilesWithOptions returns latest profile projections matching query with minimal sorting/pagination options.
func (s *Read) SearchProfilesWithOptions(
	ctx context.Context,
	query string,
	sort string,
	limit int,
	offset int,
) ([]ProfileProjection, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	query = strings.TrimSpace(query)
	if query == "" {
		return []ProfileProjection{}, nil
	}
	sort = strings.ToLower(strings.TrimSpace(sort))
	if sort == "" {
		sort = "relevant"
	}
	if sort != "relevant" {
		return nil, fmt.Errorf("unsupported profile sort: %s", sort)
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	if offset < 0 {
		return nil, fmt.Errorf("offset must be non-negative")
	}
	if offset > 5000 {
		return nil, fmt.Errorf("offset exceeds maximum allowed value")
	}

	catchupSince := time.Now().Add(-recentProfileMetadataCatchupWindow).Unix()

	rows, err := s.pool.Query(ctx, `
		WITH latest_metadata AS (
			SELECT DISTINCT ON (events.pubkey)
				events.pubkey,
				events.id AS metadata_event_id,
				events.created_at AS metadata_created_at,
				events.content AS profile_text
			FROM events
			LEFT JOIN profiles_latest ON profiles_latest.pubkey = events.pubkey
			WHERE events.kind = 0
			  AND events.created_at >= $4::bigint
			  AND (
				profiles_latest.pubkey IS NULL
				OR events.created_at > profiles_latest.metadata_created_at
				OR (events.created_at = profiles_latest.metadata_created_at AND events.id < profiles_latest.metadata_event_id)
			  )
			ORDER BY events.pubkey, events.created_at DESC, events.id ASC
		),
		-- Filters directly on profiles_latest columns/expressions (not a
		-- derived CTE) so the planner can use the existing GIN indexes:
		-- idx_profiles_latest_search_tsv, idx_profiles_latest_pubkey_trgm,
		-- idx_profiles_latest_search_text_trgm. The combined
		-- name||display_name||about||nip05 predicate below must stay
		-- textually identical to idx_profiles_latest_search_text_trgm's
		-- indexed expression, or Postgres falls back to a sequential scan
		-- of the whole table (measured: ~1.5s vs ~150ms indexed on 780K rows).
		projected_matches AS (
			SELECT
				profiles_latest.pubkey,
				profiles_latest.metadata_event_id,
				profiles_latest.metadata_created_at,
				profiles_latest.profile_json::text AS profile_text,
				ts_rank_cd(profiles_latest.search_tsv, websearch_to_tsquery('simple', $1)) AS rank
			FROM profiles_latest
			LEFT JOIN latest_metadata ON latest_metadata.pubkey = profiles_latest.pubkey
			WHERE latest_metadata.pubkey IS NULL
			  AND (
				profiles_latest.search_tsv @@ websearch_to_tsquery('simple', $1)
				OR profiles_latest.pubkey ILIKE '%' || $1 || '%'
				OR (
					coalesce(profiles_latest.name, '') || ' ' ||
					coalesce(profiles_latest.display_name, '') || ' ' ||
					coalesce(profiles_latest.about, '') || ' ' ||
					coalesce(profiles_latest.nip05, '')
				) ILIKE '%' || $1 || '%'
			  )
		),
		-- latest_metadata rows are bounded by recentProfileMetadataCatchupWindow
		-- (small; verified 0 rows in the common case), so a plain scan here is
		-- cheap regardless of indexing.
		pending_matches AS (
			SELECT
				pubkey,
				metadata_event_id,
				metadata_created_at,
				profile_text,
				ts_rank_cd(
					to_tsvector('simple', coalesce(pubkey, '') || ' ' || coalesce(profile_text, '')),
					websearch_to_tsquery('simple', $1)
				) AS rank
			FROM latest_metadata
			WHERE
				to_tsvector('simple', coalesce(pubkey, '') || ' ' || coalesce(profile_text, '')) @@ websearch_to_tsquery('simple', $1)
				OR pubkey ILIKE '%' || $1 || '%'
				OR coalesce(profile_text, '') ILIKE '%' || $1 || '%'
		),
		ranked AS (
			SELECT pubkey, metadata_event_id, metadata_created_at, profile_text, rank FROM projected_matches
			UNION ALL
			SELECT pubkey, metadata_event_id, metadata_created_at, profile_text, rank FROM pending_matches
		)
		SELECT pubkey, metadata_event_id, metadata_created_at, profile_text
		FROM ranked
		ORDER BY rank DESC, metadata_created_at DESC, metadata_event_id DESC
		LIMIT $2
		OFFSET $3
	`, query, limit, offset, catchupSince)
	if err != nil {
		return nil, fmt.Errorf("search profiles with options: %w", err)
	}
	return scanProfileSearchRows(rows, limit)
}

// SearchProjectedProfileMatches reads indexed metadata for the related page
// after an exact profile hit. The tsvector includes the full public key and
// the trigram expression also matches keys embedded inside metadata fields.
func (s *Read) SearchProjectedProfileMatches(ctx context.Context, key string, limit, offset int) ([]ProfileProjection, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	if limit < 1 || limit > 100 || offset < 0 || offset > 5000 {
		return nil, fmt.Errorf("invalid projected profile search page")
	}
	rows, err := s.pool.Query(ctx, `
		SELECT pubkey, metadata_event_id, metadata_created_at, profile_json::text
		FROM profiles_latest
		WHERE search_tsv @@ plainto_tsquery('simple', $1)
		   OR (coalesce(name, '') || ' ' || coalesce(display_name, '') || ' ' ||
		       coalesce(about, '') || ' ' || coalesce(nip05, '')) ILIKE '%' || $1 || '%'
		ORDER BY ts_rank_cd(search_tsv, plainto_tsquery('simple', $1)) DESC,
		         metadata_created_at DESC, metadata_event_id DESC
		LIMIT $2 OFFSET $3
	`, key, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("search projected profile matches: %w", err)
	}
	return scanProfileSearchRows(rows, limit)
}

func scanProfileSearchRows(rows pgx.Rows, limit int) ([]ProfileProjection, error) {
	defer rows.Close()

	out := make([]ProfileProjection, 0, limit)
	for rows.Next() {
		var row ProfileProjection
		var profileText string
		if err := rows.Scan(&row.Pubkey, &row.MetadataEventID, &row.MetadataCreatedAt, &profileText); err != nil {
			return nil, fmt.Errorf("scan searched profile row: %w", err)
		}
		row.ProfileJSON = json.RawMessage(profileText)
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read searched profile rows: %w", err)
	}
	return out, nil
}

// SuggestProfiles returns lightweight profile suggestions for typeahead search.
func (s *Read) SuggestProfiles(ctx context.Context, query string, limit int) ([]ProfileProjection, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	query = strings.TrimSpace(query)
	if query == "" {
		return []ProfileProjection{}, nil
	}
	query = strings.TrimPrefix(strings.TrimPrefix(query, "@"), "#")
	query = strings.TrimSpace(query)
	if query == "" {
		return []ProfileProjection{}, nil
	}
	if limit <= 0 {
		limit = 8
	}
	if limit > 20 {
		limit = 20
	}

	catchupSince := time.Now().Add(-recentProfileMetadataCatchupWindow).Unix()

	rows, err := s.pool.Query(ctx, `
		WITH latest_metadata AS (
			SELECT DISTINCT ON (events.pubkey)
				events.pubkey,
				events.id AS metadata_event_id,
				events.created_at AS metadata_created_at,
				events.content AS profile_text
			FROM events
			LEFT JOIN profiles_latest ON profiles_latest.pubkey = events.pubkey
			WHERE events.kind = 0
			  AND events.created_at >= $3::bigint
			  AND (
				profiles_latest.pubkey IS NULL
				OR events.created_at > profiles_latest.metadata_created_at
				OR (events.created_at = profiles_latest.metadata_created_at AND events.id < profiles_latest.metadata_event_id)
			  )
			ORDER BY events.pubkey, events.created_at DESC, events.id ASC
		),
		-- See SearchProfilesWithOptions: filters directly on profiles_latest
		-- so the planner can use idx_profiles_latest_pubkey_trgm and
		-- idx_profiles_latest_search_text_trgm instead of sequentially
		-- scanning the whole table.
		projected_matches AS (
			SELECT
				profiles_latest.pubkey,
				profiles_latest.metadata_event_id,
				profiles_latest.metadata_created_at,
				profiles_latest.profile_json::text AS profile_text,
				CASE
					WHEN profiles_latest.pubkey ILIKE $1 || '%' THEN 4
					WHEN coalesce(profiles_latest.name, '') ILIKE $1 || '%' THEN 3
					WHEN coalesce(profiles_latest.display_name, '') ILIKE $1 || '%' THEN 3
					WHEN coalesce(profiles_latest.nip05, '') ILIKE $1 || '%' THEN 2
					ELSE 0
				END AS prefix_score,
				GREATEST(
					similarity(profiles_latest.pubkey, $1),
					similarity(coalesce(profiles_latest.name, ''), $1),
					similarity(coalesce(profiles_latest.display_name, ''), $1),
					similarity(coalesce(profiles_latest.nip05, ''), $1)
				) AS sim
			FROM profiles_latest
			LEFT JOIN latest_metadata ON latest_metadata.pubkey = profiles_latest.pubkey
			WHERE latest_metadata.pubkey IS NULL
			  AND (
				profiles_latest.pubkey ILIKE '%' || $1 || '%'
				OR (
					coalesce(profiles_latest.name, '') || ' ' ||
					coalesce(profiles_latest.display_name, '') || ' ' ||
					coalesce(profiles_latest.about, '') || ' ' ||
					coalesce(profiles_latest.nip05, '')
				) ILIKE '%' || $1 || '%'
			  )
		),
		-- latest_metadata rows only ever carry raw event content (no parsed
		-- name/display_name/nip05), so only a pubkey match is meaningful here
		-- — matches the original query's behavior, which set those fields to
		-- '' for this branch.
		pending_matches AS (
			SELECT
				pubkey,
				metadata_event_id,
				metadata_created_at,
				profile_text,
				CASE WHEN pubkey ILIKE $1 || '%' THEN 4 ELSE 0 END AS prefix_score,
				similarity(pubkey, $1) AS sim
			FROM latest_metadata
			WHERE pubkey ILIKE '%' || $1 || '%'
		),
		ranked AS (
			SELECT pubkey, metadata_event_id, metadata_created_at, profile_text, prefix_score, sim FROM projected_matches
			UNION ALL
			SELECT pubkey, metadata_event_id, metadata_created_at, profile_text, prefix_score, sim FROM pending_matches
		)
		SELECT pubkey, metadata_event_id, metadata_created_at, profile_text
		FROM ranked
		ORDER BY prefix_score DESC, sim DESC, metadata_created_at DESC, metadata_event_id DESC
		LIMIT $2
	`, query, limit, catchupSince)
	if err != nil {
		return nil, fmt.Errorf("suggest profiles: %w", err)
	}
	defer rows.Close()

	out := make([]ProfileProjection, 0, limit)
	for rows.Next() {
		var row ProfileProjection
		var profileText string
		if err := rows.Scan(&row.Pubkey, &row.MetadataEventID, &row.MetadataCreatedAt, &profileText); err != nil {
			return nil, fmt.Errorf("scan suggested profile row: %w", err)
		}
		row.ProfileJSON = json.RawMessage(profileText)
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read suggested profile rows: %w", err)
	}
	return out, nil
}

// SuggestHashtags returns lightweight hashtag suggestions for typeahead search.
func (s *Read) SuggestHashtags(ctx context.Context, query string, limit int) ([]TrendingHashtag, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	query = strings.ToLower(strings.TrimSpace(query))
	query = strings.TrimPrefix(strings.TrimPrefix(query, "#"), "@")
	query = strings.TrimSpace(query)
	if query == "" {
		return []TrendingHashtag{}, nil
	}
	if limit <= 0 {
		limit = 8
	}
	if limit > 20 {
		limit = 20
	}
	// Ranked by unique authors before raw event count: event_hashtags rows
	// are already Web-of-Trust gated at projection time, and unique-author
	// ordering means spamming a tag from one account cannot push it up the
	// typeahead — inflating it requires many distinct trusted authors.
	// The 30-day bound keeps a short prefix on the (hashtag, created_at)
	// index instead of aggregating the whole table.
	cutoff := time.Now().UTC().Add(-30 * 24 * time.Hour).Unix()
	rows, err := s.pool.Query(ctx, `
		SELECT
			hashtag,
			COUNT(*) AS event_count,
			COUNT(DISTINCT author_pubkey) AS unique_authors
		FROM event_hashtags
		WHERE hashtag LIKE $1 || '%'
		  AND hashtag !~ '^[0-9]+$'
		  AND created_at >= $3
		GROUP BY hashtag
		ORDER BY unique_authors DESC, event_count DESC, hashtag ASC
		LIMIT $2
	`, query, limit, cutoff)
	if err != nil {
		return nil, fmt.Errorf("suggest hashtags: %w", err)
	}
	defer rows.Close()

	out := make([]TrendingHashtag, 0, limit)
	for rows.Next() {
		var row TrendingHashtag
		if err := rows.Scan(&row.Hashtag, &row.EventCount, &row.UniqueAuthors); err != nil {
			return nil, fmt.Errorf("scan suggested hashtag row: %w", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read suggested hashtag rows: %w", err)
	}
	return out, nil
}
