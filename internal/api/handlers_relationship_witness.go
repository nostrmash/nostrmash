package api

import (
	"net/http"
	"strings"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// RelationshipWitnessHandler scopes one operator-provisioned token to this
// decision RPC. Standard public HTTP and DB-pressure middleware still applies.
func (h Handlers) RelationshipWitnessHandler() http.Handler {
	if strings.TrimSpace(h.relationshipWitnessToken) == "" {
		return http.NotFoundHandler()
	}
	inFlight := make(chan struct{}, 1)
	limiter := newMinuteRateLimiter(12)
	return RequireBearerToken(h.relationshipWitnessToken, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		select {
		case inFlight <- struct{}{}:
			defer func() { <-inFlight }()
		default:
			setRateLimitRetryAfter(w, 1)
			writeError(r.Context(), w, http.StatusTooManyRequests, "rate_limited", "relationship verification is busy")
			return
		}
		if !limiter.Allow() {
			setRateLimitRetryAfter(w, 60)
			writeError(r.Context(), w, http.StatusTooManyRequests, "rate_limited", "relationship verification budget exhausted")
			return
		}
		h.revalidateRelationshipWitnesses(w, r)
	}))
}

func (h Handlers) revalidateRelationshipWitnesses(w http.ResponseWriter, r *http.Request) {
	const witnessBodyLimit = 3 << 20
	var req struct {
		Witnesses []readmodel.FollowWitness `json:"witnesses"`
	}
	if !decodeJSONBodyLimited(w, r, witnessBodyLimit, &req, true) {
		return
	}
	if len(req.Witnesses) < 1 || len(req.Witnesses) > readmodel.MaxFollowWitnesses {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a bounded list of relationship witnesses")
		return
	}
	seen := make(map[readmodel.FollowPair]struct{}, len(req.Witnesses))
	for _, witness := range req.Witnesses {
		pair := witness.FollowPair
		if !creatorKey(pair.FollowerPubkey) || !creatorKey(pair.FollowedPubkey) ||
			pair.FollowerPubkey == pair.FollowedPubkey || !creatorKey(witness.SourceEventID) ||
			(witness.Status != "present" && witness.Status != "absent") {
			writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "each witness requires a directed pair, source event ID and definitive status")
			return
		}
		if _, exists := seen[pair]; exists {
			writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "witness pairs must be unique")
			return
		}
		seen[pair] = struct{}{}
	}
	result, err := h.service.RevalidateFollowWitnesses(r.Context(), req.Witnesses)
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "relationship witnesses could not be revalidated")
		return
	}
	writeJSON(w, http.StatusOK, result)
}
