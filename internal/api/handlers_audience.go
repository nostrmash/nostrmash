package api

import (
	"net/http"

	"github.com/nostrmash/nostrmash/internal/metrics"
)

func (h Handlers) GetAudience(w http.ResponseWriter, r *http.Request) {
	if !h.audienceEnabled {
		writeError(r.Context(), w, http.StatusNotFound, "not_found", "audience endpoint is disabled")
		return
	}
	key := normalizePathPubkey(r.PathValue("pubkey"))
	if !isOpenRankingPubkey(key) {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_pubkey", "pubkey must be a Nostr public key")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	result := h.service.GetAudience(r.Context(), key, h.audienceQualified)
	metrics.RecordAudienceResult(string(result.Observed.Status), string(result.Qualified.Status))
	writeJSON(w, http.StatusOK, result)
}
