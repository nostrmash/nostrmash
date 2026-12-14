package api

import (
	"encoding/json"
	"net/http"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const openRankingRecommendationsAlgorithm = "nostrmash-global-profile-reputation-v1"

func (h Handlers) GetGlobalRecommendations(w http.ResponseWriter, r *http.Request) {
	if !h.openRankingExtensions.Recommendations {
		writeError(r.Context(), w, http.StatusNotFound, "not_found", "recommendations endpoint is disabled")
		return
	}
	var raw json.RawMessage
	if r.URL.Query().Has("limit") {
		raw = []byte(r.URL.Query().Get("limit"))
		if len(raw) == 0 {
			raw = []byte("0")
		}
	}
	limit, ok := openRankingPageLimit(w, r, raw)
	if !ok {
		return
	}
	result, err := h.service.GetGlobalRecommendations(r.Context(), limit)
	if ttl := h.openRankingPublicationTTL(w, r, result.PublishedAt, result.Building, err); ttl > 0 {
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, result)
	}
}

func (h Handlers) PostOpenRankingRecommendations(w http.ResponseWriter, r *http.Request) {
	var req openRankingRequest
	if !decodeOpenRankingRequest(w, r, &req, openRankingRecommendationsAlgorithm) {
		return
	}
	limit, ok := openRankingPageLimit(w, r, req.Limit)
	if !ok {
		return
	}
	result, err := h.service.GetGlobalRecommendations(r.Context(), limit)
	ttl := h.openRankingPublicationTTL(w, r, result.PublishedAt, result.Building, err)
	if ttl > 0 {
		writeJSON(w, http.StatusOK, struct {
			Results []readmodel.Recommendation `json:"results"`
			TTL     int                        `json:"ttl"`
		}{result.Items, ttl})
	}
}
