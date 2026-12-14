package api

import (
	"net/http"
	"strings"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// RelationshipWitnessHandler scopes one operator-provisioned token to this
// decision RPC. Standard public HTTP and DB-pressure middleware still applies.
func (h Handlers) RelationshipWitnessHandler() http.Handler {
	return h.relationshipDecisionHandler(12, h.revalidateRelationshipWitnesses)
}

func (h Handlers) MutualCandidateHandler() http.Handler {
	return h.relationshipDecisionHandler(30, h.readMutualCandidatePage)
}

func (h Handlers) relationshipDecisionHandler(requestsPerMinute int, next http.HandlerFunc) http.Handler {
	if strings.TrimSpace(h.relationshipWitnessToken) == "" {
		return http.NotFoundHandler()
	}
	inFlight := make(chan struct{}, 1)
	limiter := newMinuteRateLimiter(requestsPerMinute)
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
		next(w, r)
	}))
}

func (h Handlers) revalidateRelationshipWitnesses(w http.ResponseWriter, r *http.Request) {
	const witnessBodyLimit = 3 << 20
	var req struct {
		Witnesses   []readmodel.FollowWitness `json:"witnesses"`
		MutualOwner *struct {
			Pubkey  string `json:"pubkey"`
			EventID string `json:"event_id"`
		} `json:"mutual_owner,omitempty"`
	}
	if !decodeJSONBodyLimited(w, r, witnessBodyLimit, &req, true) {
		return
	}
	if req.MutualOwner == nil && (len(req.Witnesses) < 1 || len(req.Witnesses) > readmodel.MaxFollowWitnesses) ||
		req.MutualOwner != nil && (req.Witnesses == nil || len(req.Witnesses) > readmodel.MaxMutualRosterCandidates ||
			!creatorKey(req.MutualOwner.Pubkey) || !creatorKey(req.MutualOwner.EventID)) {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a bounded list of relationship witnesses")
		return
	}
	seen := make(map[readmodel.FollowPair]struct{}, len(req.Witnesses))
	for _, witness := range req.Witnesses {
		pair := witness.FollowPair
		if !creatorKey(pair.FollowerPubkey) || !creatorKey(pair.FollowedPubkey) ||
			pair.FollowerPubkey == pair.FollowedPubkey || !creatorKey(witness.SourceEventID) ||
			(req.MutualOwner != nil && pair.FollowedPubkey != req.MutualOwner.Pubkey) ||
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
	var result readmodel.FollowWitnessValidation
	var err error
	if req.MutualOwner != nil {
		result, err = h.service.RevalidateMutualFollowWitnesses(r.Context(), req.MutualOwner.Pubkey, req.MutualOwner.EventID, req.Witnesses)
	} else {
		result, err = h.service.RevalidateFollowWitnesses(r.Context(), req.Witnesses)
	}
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "relationship witnesses could not be revalidated")
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (h Handlers) readMutualCandidatePage(w http.ResponseWriter, r *http.Request) {
	var req readmodel.MutualCandidateRequest
	if !decodeJSONBodyLimited(w, r, 1024, &req, true) {
		return
	}
	if !creatorKey(req.OwnerPubkey) || (req.OwnerEventID != "" && !creatorKey(req.OwnerEventID)) ||
		(req.After != "" && (!creatorKey(req.After) || req.OwnerEventID == "")) {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected an owner and a pinned owner event for cursor continuation")
		return
	}
	result, err := h.service.ReadMutualCandidatePage(r.Context(), req)
	if err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "mutual candidates could not be verified within the read budget")
		return
	}
	writeJSON(w, http.StatusOK, result)
}
