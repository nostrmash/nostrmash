package api

import (
	"errors"
	"net/http"
	"time"

	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type rankedFollowerItem struct {
	Pubkey string  `json:"pubkey"`
	Score  float64 `json:"score"`
	Ranked bool    `json:"ranked"`
}

// GetRankedFollowers returns the exact top K from the current local follower
// projection and one published trust score generation.
func (h Handlers) GetRankedFollowers(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	w.Header().Set("Cache-Control", "no-store")
	if !h.rankedFollowersEnabled {
		writeError(ctx, w, http.StatusNotImplemented, "feature_unavailable", "ranked followers are not enabled")
		return
	}
	pubkey := query.CanonicalizePubkey(r.PathValue("pubkey"))
	if pubkey == "" {
		writeError(ctx, w, http.StatusBadRequest, "invalid_request", "valid profile pubkey is required")
		return
	}
	if r.URL.Query().Has("cursor") || r.URL.Query().Has("offset") {
		writeError(ctx, w, http.StatusBadRequest, "invalid_request", "ranked followers return one exact initial page")
		return
	}
	limit, err := parseBoundedPositiveInt(r, "limit", 20, 100)
	if err != nil {
		writeError(ctx, w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	page, err := h.service.GetRankedFollowers(ctx, pubkey, limit, h.openRankingMaxScoreAge)
	switch {
	case query.IsUnsupportedCapability(err):
		writeError(ctx, w, http.StatusNotImplemented, "feature_unavailable", "ranked followers are not supported")
		return
	case errors.Is(err, readmodel.ErrRankedFollowersBudget):
		writeError(ctx, w, http.StatusServiceUnavailable, "ranked_followers_over_budget", "the requested exact ranking could not be established")
		return
	case err != nil:
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "ranked follower evidence could not be read")
		return
	case page.PublishedAt == nil || time.Since(*page.PublishedAt) > h.openRankingMaxScoreAge:
		writeError(ctx, w, http.StatusServiceUnavailable, "ranking_unavailable", "no fresh trust score generation is available")
		return
	}
	items := make([]rankedFollowerItem, len(page.Items))
	for i, item := range page.Items {
		items[i] = rankedFollowerItem(item)
	}
	output := map[string]any{
		"pubkey": pubkey, "items": items, "coverage": "locally_indexed",
		"result": "exact_top_k", "score_run_id": page.RunID, "score_published_at": page.PublishedAt,
	}
	if page.Total != nil {
		output["total"] = *page.Total
	}
	writeJSON(w, http.StatusOK, output)
}
