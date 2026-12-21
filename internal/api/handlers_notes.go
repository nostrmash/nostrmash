package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func (h Handlers) GetNoteSummary(w http.ResponseWriter, r *http.Request) {
	eventID := strings.TrimSpace(r.PathValue("event_id"))
	if eventID == "" {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "event id is required")
		return
	}
	includeReportCount, err := parseBoolQuery(r, "include_report_count", false)
	if err != nil {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	includeActivity, err := parseBoolQuery(r, "include_activity", true)
	if err != nil {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	includeIndexTiming, err := parseBoolQuery(r, "include_index_timing", false)
	if err != nil {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	reference := query.EventLookupReference(eventID, r.URL.Query().Get("nevent"))
	if reference != eventID {
		w.Header().Set("Cache-Control", "private, no-store")
	}
	summary, err := h.service.GetNotePageSummary(directLookupContext(r, readmodel.FallbackNoteSummary), reference, includeActivity)
	if err != nil {
		if writeDirectLookupUnavailable(w, r, err, "event not found") {
			return
		}
		if query.IsNotFound(err) {
			writeError(r.Context(), w, http.StatusNotFound, "not_found", "event not found")
			return
		}
		writeError(r.Context(), w, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	counts := map[string]any{
		"reply_count":    summary.Counts.ReplyCount,
		"reaction_count": summary.Counts.ReactionCount,
		"repost_count":   summary.Counts.RepostCount,
		"zap_count":      summary.Counts.ZapCount,
		"zap_msats":      summary.Counts.ZapMSats,
	}
	if summary.Counts.TrustedEngagementShare != nil {
		counts["trusted_engagement_share"] = *summary.Counts.TrustedEngagementShare
	}
	if summary.Counts.ReactionCount == 0 && summary.Counts.NoReactionBreakdown {
		// Presence, including a null share, distinguishes a known zero from
		// older or partial projections that still need the counts endpoint.
		counts["reaction_breakdown"] = []any{}
		counts["trusted_engagement_share"] = summary.Counts.TrustedEngagementShare
	}
	if summary.Counts.QuoteCount > 0 {
		counts["quote_count"] = summary.Counts.QuoteCount
	}
	payload := map[string]any{
		"event_id": summary.EventID,
		"event":    summary.Event,
		"author": map[string]any{
			"pubkey":              summary.Author.Profile.Pubkey,
			"metadata_event_id":   summary.Author.Profile.MetadataEventID,
			"metadata_created_at": summary.Author.Profile.MetadataCreatedAt,
			"profile":             summary.Author.Profile.ProfileJSON,
			"stats": map[string]any{
				"follower_count":     summary.Author.Stats.FollowerCount,
				"following_count":    summary.Author.Stats.FollowingCount,
				"note_count":         summary.Author.Stats.NoteCount,
				"reply_count":        summary.Author.Stats.ReplyCount,
				"recent_activity_at": summary.Author.Stats.RecentActivityAt,
			},
		},
		"counts":      counts,
		"measurement": metricMeasurement(noteCountsProjectionVersion),
		"media": map[string]any{
			"has_image":        summary.Media.HasImage,
			"has_video":        summary.Media.HasVideo,
			"has_link":         summary.Media.HasLink,
			"has_article":      summary.Media.HasArticle,
			"attachment_count": summary.Media.AttachmentCount,
		},
		"thread": map[string]any{
			"root_event_id":        summary.RootEventID,
			"parent_event_id":      summary.ParentEventID,
			"missing_ancestor_ids": summary.MissingAncestorIDs,
		},
		"quote_repost_context": map[string]any{
			"reference_event_id": summary.ReferenceEventID,
			"reference_event":    summary.ReferenceEvent,
		},
		"consistency": summary.Consistency,
	}
	if includeIndexTiming && !summary.Partial {
		if indexedAt := h.eventFirstIndexedAt(r.Context(), summary.EventID); !indexedAt.IsZero() {
			payload["first_indexed_at"] = indexedAt
		}
	}
	if includeReportCount && !summary.Partial {
		if status := h.summaryReportCount(r.Context(), "e", summary.EventID); status != nil {
			payload["report_status"] = status
		}
	}
	if summary.Partial {
		w.Header().Set("Cache-Control", "no-store")
		payload["partial"] = true
	}
	if ads, adsErr := h.service.TopZapAdsByEventIDs(r.Context(), []string{eventID}); adsErr == nil {
		if ad, ok := readmodel.LookupTopZap(ads, eventID); ok {
			payload["top_zap"] = readmodel.TopZapPayload(ad)
			if merged, mergeErr := readmodel.MergeTopZapIntoRaw(summary.Event, ad); mergeErr == nil && len(merged) > 0 {
				payload["event"] = merged
			}
		}
	}
	if summary.QuoteRepostLinkage != nil {
		recent := make([]map[string]any, 0, len(summary.QuoteRepostLinkage.RecentActivity))
		for _, activity := range summary.QuoteRepostLinkage.RecentActivity {
			item := map[string]any{
				"event_id":     activity.EventID,
				"actor_pubkey": activity.ActorPubkey,
				"created_at":   activity.CreatedAt,
				"action":       activity.Action,
				"linked_note": map[string]any{
					"event_id":      activity.LinkedNote.EventID,
					"author_pubkey": activity.LinkedNote.AuthorPubkey,
					"created_at":    activity.LinkedNote.CreatedAt,
					"content":       activity.LinkedNote.Content,
				},
			}
			if strings.TrimSpace(activity.Quote) != "" {
				item["quote"] = activity.Quote
			}
			recent = append(recent, item)
		}
		payload["quote_repost_context"].(map[string]any)["linkage"] = map[string]any{
			"event_id":        summary.QuoteRepostLinkage.EventID,
			"quote_count":     summary.QuoteRepostLinkage.QuoteCount,
			"repost_count":    summary.QuoteRepostLinkage.RepostCount,
			"recent_activity": recent,
		}
	}
	if summary.ConversationActivity != nil {
		payload["conversation_activity"] = map[string]any{
			"replies_24h": summary.ConversationActivity.Replies24h,
			"replies_7d":  summary.ConversationActivity.Replies7d,
			"replies_30d": summary.ConversationActivity.Replies30d,
		}
	}
	writeJSON(w, http.StatusOK, payload)
}

// BatchGetNoteCounts returns per-event canonical measurements. An absent row
// is explicit, so clients can keep usable results and retry missing members.
func (h Handlers) BatchGetNoteCounts(w http.ResponseWriter, r *http.Request) {
	var req batchEventsRequest
	if !decodeJSONBodyLimited(w, r, publicBatchBodyLimitBytes, &req, false) {
		return
	}
	if len(req.IDs) < 1 || len(req.IDs) > min(50, h.maxBatchSize) {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a bounded list of event IDs")
		return
	}
	ids := make([]string, 0, len(req.IDs))
	seen := make(map[string]bool, len(req.IDs))
	for _, id := range req.IDs {
		if !creatorKey(id) {
			writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected lowercase hexadecimal event IDs")
			return
		}
		if !seen[id] {
			ids = append(ids, id)
			seen[id] = true
		}
	}
	measuredAt := time.Now().UTC()
	rows, err := h.service.GetIndexedNoteCounts(r.Context(), ids)
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "indexed counts could not be read")
		return
	}
	byID := make(map[string]query.IndexedNoteCounts, len(rows))
	for _, row := range rows {
		byID[row.EventID] = row
	}
	items := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		row, ok := byID[id]
		if !ok {
			items = append(items, map[string]any{"event_id": id, "status": "missing"})
			continue
		}
		items = append(items, map[string]any{
			"event_id": id, "status": "available", "first_indexed_at": row.FirstIndexedAt.UTC(),
			"counts": map[string]any{
				"reply_count": row.Counts.ReplyCount, "reaction_count": row.Counts.ReactionCount,
				"repost_count": row.Counts.RepostCount, "zap_count": row.Counts.ZapCount,
				"zap_msats": row.Counts.ZapMSats, "quote_count": row.Counts.QuoteCount,
			},
		})
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"measurement": metricMeasurement(noteCountsProjectionVersion), "measured_at": measuredAt, "items": items,
	})
}

func (h Handlers) eventFirstIndexedAt(ctx context.Context, eventID string) time.Time {
	if h.pool == nil {
		return time.Time{}
	}
	var firstSeen time.Time
	err := h.pool.QueryRow(ctx, "SELECT first_seen_at FROM events WHERE id = $1", eventID).Scan(&firstSeen)
	if err != nil {
		return time.Time{}
	}
	return firstSeen.UTC()
}

func (h Handlers) GetNoteRelated(w http.ResponseWriter, r *http.Request) {
	eventID := strings.TrimSpace(r.PathValue("event_id"))
	if eventID == "" {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "event id is required")
		return
	}
	limit, err := parseBoundedPositiveInt(r, "limit", 10, 50)
	if err != nil {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	related, err := h.service.GetNoteRelated(r.Context(), eventID, limit)
	degraded := false
	if err != nil {
		if query.IsNotFound(err) {
			writeError(r.Context(), w, http.StatusNotFound, "not_found", "event not found")
			return
		}
		if query.IsUnsupportedCapability(err) {
			writeError(r.Context(), w, http.StatusNotImplemented, "feature_unavailable", "related notes are not available on this deployment")
			return
		}
		recordDiscoveryDegrade(r.Context(), "note_related", "backend", err, nil)
		related = nil
		degraded = true
	}
	items := make([]map[string]any, 0, len(related))
	for _, note := range related {
		items = append(items, map[string]any{
			"event_id":      note.EventID,
			"author_pubkey": note.AuthorPubkey,
			"created_at":    note.CreatedAt,
			"content":       note.Content,
			"event":         note.Event,
			"counts": map[string]any{
				"reply_count":    note.Counts.ReplyCount,
				"reaction_count": note.Counts.ReactionCount,
				"repost_count":   note.Counts.RepostCount,
				"zap_count":      note.Counts.ZapCount,
				"zap_msats":      note.Counts.ZapMSats,
			},
			"reasons": note.Reasons,
			"score":   note.Score,
		})
	}
	h.attachTopZaps(r.Context(), items)
	payload := map[string]any{
		"event_id":    eventID,
		"related":     items,
		"consistency": "eventual",
	}
	if degraded {
		payload["degraded"] = true
	}
	writeJSON(w, http.StatusOK, payload)
}

func parseBoolQuery(r *http.Request, key string, defaultValue bool) (bool, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.ParseBool(raw)
	if err != nil {
		return false, errors.New(key + " must be a boolean")
	}
	return parsed, nil
}
