package api

import (
	"context"
	"net/http"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func (h Handlers) BatchGetRelationships(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Pairs []readmodel.FollowPair `json:"pairs"`
	}
	if !decodeJSONBodyLimited(w, r, publicBatchBodyLimitBytes, &req, false) {
		return
	}
	if len(req.Pairs) < 1 || len(req.Pairs) > min(readmodel.MaxFollowEvidencePairs, h.maxBatchSize) {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a bounded list of directed pairs")
		return
	}
	pairs := make([]readmodel.FollowPair, 0, len(req.Pairs))
	seen := make(map[readmodel.FollowPair]bool, len(req.Pairs))
	for _, pair := range req.Pairs {
		if !creatorKey(pair.FollowerPubkey) || !creatorKey(pair.FollowedPubkey) || pair.FollowerPubkey == pair.FollowedPubkey {
			writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "each pair must contain two different lowercase hexadecimal pubkeys")
			return
		}
		if !seen[pair] {
			pairs = append(pairs, pair)
			seen[pair] = true
		}
	}

	w.Header().Set("Cache-Control", "no-store")
	ctx, cancel := context.WithTimeout(r.Context(), 1500*time.Millisecond)
	defer cancel()
	asOf := time.Now().UTC()
	items, err := h.service.ReadFollowEvidence(ctx, pairs)
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "relationship evidence could not be read")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"coverage": "locally_indexed", "as_of": asOf, "items": items,
	})
}
