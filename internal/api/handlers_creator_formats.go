package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

func (h Handlers) GetCreatorPublicBookmarks(w http.ResponseWriter, r *http.Request) {
	if !h.requireStatsPool(w, r) {
		return
	}
	id := r.PathValue("id")
	if !creatorKey(id) {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a hexadecimal event ID")
		return
	}
	measuredAt := time.Now().UTC()
	var count int64
	var projectedAt *time.Time
	err := h.pool.QueryRow(r.Context(), `
		SELECT coalesce(b.bookmark_count,0),b.projected_at
		FROM events e LEFT JOIN note_bookmark_stats b ON b.event_id=e.id
		WHERE e.id=$1 AND e.kind IN (1,30023)
	`, id).Scan(&count, &projectedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(r.Context(), w, http.StatusNotFound, "not_found", "note or article not found")
		return
	}
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "public bookmarks could not be read")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"event_id": id, "count": count, "measured_at": measuredAt, "projected_at": projectedAt,
		"measurement": metricMeasurement("public-bookmarks-v1"),
	})
}

const analyticsPollVoteLimit = 10000

type analyticsPollOption struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	Votes int    `json:"votes"`
}

type analyticsPoll struct {
	EventID     string                `json:"event_id"`
	Author      string                `json:"author"`
	Question    string                `json:"question"`
	CreatedAt   int64                 `json:"created_at"`
	EndsAt      *int64                `json:"ends_at,omitempty"`
	Multiple    bool                  `json:"multiple"`
	Status      string                `json:"status"`
	Voters      *int                  `json:"voters"`
	Options     []analyticsPollOption `json:"options"`
	ScopeRelays []string              `json:"scope_relays"`
	MeasuredAt  time.Time             `json:"measured_at"`
}

func (h Handlers) GetCreatorPoll(w http.ResponseWriter, r *http.Request) {
	if !h.requireStatsPool(w, r) {
		return
	}
	id := r.PathValue("id")
	if !creatorKey(id) {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a hexadecimal poll ID")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2500*time.Millisecond)
	defer cancel()
	poll, err := h.readCreatorPoll(ctx, id, time.Now().UTC())
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		writeError(ctx, w, http.StatusNotFound, "not_found", "poll not found")
	case err != nil:
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "poll responses could not be read")
	default:
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, poll)
	}
}

func (h Handlers) readCreatorPoll(ctx context.Context, id string, now time.Time) (analyticsPoll, error) {
	out := analyticsPoll{EventID: id, Status: "unavailable", MeasuredAt: now,
		Options: []analyticsPollOption{}, ScopeRelays: []string{}}
	var raw []byte
	if err := h.pool.QueryRow(ctx, `SELECT pubkey,left(content,2000),created_at,raw_json FROM events WHERE id=$1 AND kind=1068`, id).
		Scan(&out.Author, &out.Question, &out.CreatedAt, &raw); err != nil {
		return out, err
	}
	retainedSince, _, err := creatorMeasurementWindow(now)
	if err != nil {
		return out, err
	}
	if out.CreatedAt < retainedSince {
		return out, nil
	}
	var event struct {
		Tags [][]string `json:"tags"`
	}
	if err := json.Unmarshal(raw, &event); err != nil {
		return out, err
	}
	choices := make(map[string]int)
	relays := make(map[string]bool)
	for _, tag := range event.Tags {
		if len(tag) < 2 {
			continue
		}
		switch tag[0] {
		case "option":
			if len(tag) != 3 || tag[1] == "" || len(tag[1]) > 128 || strings.TrimSpace(tag[2]) == "" || len(tag[2]) > 1024 {
				continue
			}
			if _, present := choices[tag[1]]; !present {
				choices[tag[1]] = len(out.Options)
				out.Options = append(out.Options, analyticsPollOption{ID: tag[1], Label: tag[2]})
			}
		case "polltype":
			out.Multiple = strings.EqualFold(tag[1], "multiplechoice")
		case "endsAt":
			if at, err := strconv.ParseInt(tag[1], 10, 64); err == nil && at >= out.CreatedAt && at <= 253402300799 {
				out.EndsAt = &at
			}
		case "relay":
			if relay, err := relayurl.Normalize(tag[1], relayurl.NormalizeOptions{}); err == nil && !relays[relay] && len(relay) <= 512 {
				relays[relay] = true
				out.ScopeRelays = append(out.ScopeRelays, relay)
			}
		}
	}
	if len(out.Options) < 2 || len(out.Options) > 24 || len(out.ScopeRelays) == 0 || len(out.ScopeRelays) > 32 {
		// Bounded and valid scopes are needed before interpreting a zero.
		out.Options = nil
		out.ScopeRelays = nil
		return out, nil
	}
	end := now.Unix()
	if out.EndsAt != nil {
		end = min(end, *out.EndsAt)
	}
	rows, err := h.pool.Query(ctx, creatorPollVotesSQL, id, out.CreatedAt, end, out.ScopeRelays, analyticsPollVoteLimit+1)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	voters, scanned := 0, 0
	for rows.Next() {
		var selected []string
		if err := rows.Scan(&selected); err != nil {
			return out, err
		}
		scanned++
		if scanned > analyticsPollVoteLimit {
			out.Status = "limited"
			out.Options = nil
			return out, nil
		}
		if !out.Multiple && len(selected) > 1 {
			selected = selected[:1]
		}
		counted := make(map[string]bool)
		for _, choice := range selected {
			if index, valid := choices[choice]; valid && !counted[choice] {
				out.Options[index].Votes++
				counted[choice] = true
			}
		}
		if len(counted) > 0 {
			voters++
		}
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	out.Status, out.Voters = "observed", &voters
	return out, nil
}

const creatorPollVotesSQL = `
	WITH current_votes AS MATERIALIZED (
		SELECT DISTINCT ON (v.pubkey) v.id,v.raw_json
		FROM event_tags ref JOIN events v ON v.id=ref.event_id
		WHERE ref.tag_name='e' AND ref.value=$1 AND ref.value_index=0 AND v.kind=1018
		  AND v.created_at BETWEEN $2 AND $3
		  AND NOT EXISTS (SELECT 1 FROM event_tags earlier WHERE earlier.event_id=v.id AND earlier.tag_name='e'
		    AND earlier.value_index=0 AND earlier.tag_index<ref.tag_index)
		  AND EXISTS (SELECT 1 FROM event_relays er WHERE er.event_id=v.id AND er.relay_url=ANY($4::text[]))
		ORDER BY v.pubkey,v.created_at DESC,v.id ASC LIMIT $5
	)
	-- The normalized tag index locates the poll target. Response choices
	-- are kept in the signed payload, including after index compaction.
	SELECT ARRAY(
	  SELECT response.tag->>1
	  FROM jsonb_array_elements(CASE WHEN jsonb_typeof(v.raw_json->'tags')='array'
	    THEN v.raw_json->'tags' ELSE '[]'::jsonb END) WITH ORDINALITY AS response(tag,ord)
	  WHERE jsonb_typeof(response.tag)='array' AND response.tag->>0='response'
	    AND jsonb_typeof(response.tag->1)='string'
	  ORDER BY response.ord LIMIT 100
	)
	FROM current_votes v
`
