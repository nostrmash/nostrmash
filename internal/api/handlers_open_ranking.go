package api

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/logging"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const (
	OpenRankingCapabilitiesPath = "/.well-known/open-ranking.json"
	OpenRankingStatsPath        = "/stats/pubkey"
	OpenRankingRankPath         = "/rank/pubkeys"

	openRankingAlgorithm = "nostrmash-trust-v1"
	openRankingMaxKeys   = 1000
	openRankingBodyLimit = 128 << 10
)

type openRankingRequest struct {
	Algorithm json.RawMessage `json:"algorithm"`
	Pubkey    json.RawMessage `json:"pubkey"`
	Pubkeys   json.RawMessage `json:"pubkeys"`
	Limit     json.RawMessage `json:"limit"`
}

type openRankingScore struct {
	Pubkey string  `json:"pubkey"`
	Rank   float64 `json:"rank"`
}

func (h Handlers) GetOpenRankingCapabilities(w http.ResponseWriter, _ *http.Request) {
	type algorithm struct {
		ID          string `json:"id"`
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	algorithms := []algorithm{{
		ID:          openRankingAlgorithm,
		Name:        "NostrMash global trust",
		Description: "Global trust score from the NostrMash index. Higher scores indicate stronger standing in the indexed graph.",
	}}
	writeJSON(w, http.StatusOK, map[string][]algorithm{
		OpenRankingStatsPath: algorithms,
		OpenRankingRankPath:  algorithms,
	})
}

func (h Handlers) PostOpenRankingStats(w http.ResponseWriter, r *http.Request) {
	var req openRankingRequest
	if !decodeOpenRankingRequest(w, r, &req) {
		return
	}
	var pubkey string
	if err := json.Unmarshal(req.Pubkey, &pubkey); err != nil || !isOpenRankingPubkey(pubkey) {
		writeError(r.Context(), w, http.StatusUnprocessableEntity, "invalid_pubkey", "pubkey must be 64 lowercase hexadecimal characters")
		return
	}
	scores, ready := h.openRankingScores(w, r, []string{pubkey})
	if !ready {
		return
	}
	score, ok := scores[pubkey]
	if !ok {
		writeError(r.Context(), w, http.StatusNotFound, "not_found", "pubkey is outside the NostrMash trust projection")
		return
	}
	var followers, follows *int64
	if h.audienceEnabled {
		audience := h.service.GetAudience(r.Context(), pubkey)
		follows = audience.Follows
		if audience.Observed.Status == readmodel.AudienceReady {
			followers = audience.Observed.Count
		}
	}
	writeJSON(w, http.StatusOK, struct {
		openRankingScore
		Followers *int64 `json:"followers,omitempty"`
		Follows   *int64 `json:"follows,omitempty"`
	}{openRankingScore: openRankingScore{Pubkey: pubkey, Rank: score}, Followers: followers, Follows: follows})
}

func (h Handlers) PostOpenRankingRank(w http.ResponseWriter, r *http.Request) {
	var req openRankingRequest
	if !decodeOpenRankingRequest(w, r, &req) {
		return
	}
	var pubkeys []string
	if err := json.Unmarshal(req.Pubkeys, &pubkeys); err != nil || len(pubkeys) == 0 {
		writeError(r.Context(), w, http.StatusUnprocessableEntity, "invalid_pubkeys", "pubkeys must be a non-empty array of lowercase hexadecimal pubkeys")
		return
	}
	if len(pubkeys) > openRankingMaxKeys {
		writeError(r.Context(), w, http.StatusRequestEntityTooLarge, "payload_too_large", "a batch may contain at most 1000 pubkeys")
		return
	}
	for _, pubkey := range pubkeys {
		if !isOpenRankingPubkey(pubkey) {
			writeError(r.Context(), w, http.StatusUnprocessableEntity, "invalid_pubkeys", "each pubkey must be 64 lowercase hexadecimal characters")
			return
		}
	}
	limit := uint64(len(pubkeys))
	if len(req.Limit) > 0 {
		value, err := strconv.ParseUint(string(req.Limit), 10, 64)
		if value == 0 || (err != nil && !errors.Is(err, strconv.ErrRange)) {
			writeError(r.Context(), w, http.StatusUnprocessableEntity, "invalid_limit", "limit must be a positive integer")
			return
		}
		limit = min(limit, value)
	}
	scores, ready := h.openRankingScores(w, r, pubkeys)
	if !ready {
		return
	}

	results := make([]openRankingScore, 0, len(pubkeys))
	for _, pubkey := range pubkeys {
		results = append(results, openRankingScore{Pubkey: pubkey, Rank: scores[pubkey]})
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].Rank == results[j].Rank {
			return results[i].Pubkey < results[j].Pubkey
		}
		return results[i].Rank > results[j].Rank
	})
	writeJSON(w, http.StatusOK, struct {
		Results []openRankingScore `json:"results"`
	}{Results: results[:limit]})
}

func decodeOpenRankingRequest(w http.ResponseWriter, r *http.Request, req *openRankingRequest) bool {
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		writeError(r.Context(), w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
		return false
	}
	if !decodeJSONBodyLimited(w, r, openRankingBodyLimit, req, false) {
		return false
	}
	if len(req.Algorithm) > 0 {
		var algorithm string
		if err := json.Unmarshal(req.Algorithm, &algorithm); err != nil || algorithm != openRankingAlgorithm {
			writeError(r.Context(), w, http.StatusUnprocessableEntity, "unsupported_algorithm", "only nostrmash-trust-v1 is supported")
			return false
		}
	}
	return true
}

func isOpenRankingPubkey(pubkey string) bool {
	if len(pubkey) != 64 || strings.ToLower(pubkey) != pubkey {
		return false
	}
	var decoded [32]byte
	_, err := hex.Decode(decoded[:], []byte(pubkey))
	return err == nil
}

func (h Handlers) openRankingScores(w http.ResponseWriter, r *http.Request, pubkeys []string) (map[string]float64, bool) {
	ctx := r.Context()
	snapshot, err := h.service.GetTrustRankingSnapshot(ctx, pubkeys)
	if ctx.Err() != nil {
		return nil, false
	}
	if err == nil && snapshot.PublishedAt != nil && time.Since(*snapshot.PublishedAt) <= h.openRankingMaxScoreAge {
		return snapshot.Scores, true
	}

	w.Header().Set("Retry-After", "60")
	switch {
	case err != nil:
		logging.WithRequestID(ctx, apiErrLog).Error("open_ranking_snapshot_unavailable", "error", err)
		writeError(ctx, w, http.StatusServiceUnavailable, "ranking_unavailable", "trust scores are temporarily unavailable")
	case snapshot.PublishedAt == nil && snapshot.Building:
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "building"})
	case snapshot.PublishedAt == nil:
		writeError(ctx, w, http.StatusServiceUnavailable, "ranking_unavailable", "trust scores have not been published")
	default:
		writeError(ctx, w, http.StatusServiceUnavailable, "ranking_stale", "the published trust scores are stale")
	}
	return nil, false
}
