package api

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/nostrmash/nostrmash/internal/logging"
	"github.com/nostrmash/nostrmash/internal/query"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const (
	OpenRankingCapabilitiesPath    = "/.well-known/open-ranking.json"
	OpenRankingStatsPath           = "/stats/pubkey"
	OpenRankingRankPath            = "/rank/pubkeys"
	OpenRankingSearchPath          = "/search/pubkeys"
	OpenRankingFollowersPath       = "/followers"
	OpenRankingRecommendationsPath = "/recommend/pubkeys"

	openRankingAlgorithm       = "nostrmash-trust-v1"
	openRankingSearchAlgorithm = "nostrmash-profile-relevance-v1"
	openRankingPageMax         = 100
	openRankingQueryBudget     = 2 * time.Second
	openRankingMaxKeys         = 1000
	openRankingBodyLimit       = 128 << 10
	// Bound the application cache hint independently of HTTP no-store.
	openRankingCacheHintMax = 60 * time.Second
)

// OpenRankingExtensions controls optional capability registration and
// advertisement. Both routes default off pending staging and rollout.
type OpenRankingExtensions struct {
	Search          bool
	Followers       bool
	Recommendations bool
}

type openRankingRequest struct {
	Algorithm json.RawMessage `json:"algorithm"`
	Pubkey    json.RawMessage `json:"pubkey"`
	Pubkeys   json.RawMessage `json:"pubkeys"`
	Limit     json.RawMessage `json:"limit"`
	Query     json.RawMessage `json:"query"`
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
	capabilities := map[string][]algorithm{
		OpenRankingStatsPath: algorithms,
		OpenRankingRankPath:  algorithms,
	}
	if h.openRankingExtensions.Search {
		capabilities[OpenRankingSearchPath] = []algorithm{{
			ID:          openRankingSearchAlgorithm,
			Name:        "NostrMash profile relevance",
			Description: "Query-relative order from NostrMash's indexed profile search.",
		}}
	}
	if h.openRankingExtensions.Followers {
		capabilities[OpenRankingFollowersPath] = algorithms
	}
	if h.openRankingExtensions.Recommendations {
		capabilities[OpenRankingRecommendationsPath] = []algorithm{{
			ID:          openRankingRecommendationsAlgorithm,
			Name:        "NostrMash global profile reputation",
			Description: "Published reputation from a bounded candidate pool, with local profile and moderation checks.",
		}}
	}
	writeJSON(w, http.StatusOK, capabilities)
}

func (h Handlers) PostOpenRankingStats(w http.ResponseWriter, r *http.Request) {
	var req openRankingRequest
	if !decodeOpenRankingRequest(w, r, &req, openRankingAlgorithm) {
		return
	}
	var pubkey string
	if err := json.Unmarshal(req.Pubkey, &pubkey); err != nil || !isOpenRankingPubkey(pubkey) {
		writeError(r.Context(), w, http.StatusUnprocessableEntity, "invalid_pubkey", "pubkey must be 64 lowercase hexadecimal characters")
		return
	}
	scores, ttl, publishedAt := h.openRankingScores(w, r, []string{pubkey})
	if ttl == 0 {
		return
	}
	score, ok := scores[pubkey]
	if !ok {
		writeError(r.Context(), w, http.StatusNotFound, "not_found", "pubkey is outside the NostrMash trust projection")
		return
	}
	var followers, follows, qualifiedFollowers *int64
	if h.audienceEnabled {
		audience := h.service.GetAudience(r.Context(), pubkey, h.audienceQualified)
		follows = audience.Follows
		if audience.Observed.Status == readmodel.AudienceReady {
			followers = audience.Observed.Count
		}
		ttl = openRankingTTL(publishedAt, time.Now(), h.openRankingMaxScoreAge)
		if ttl == 0 {
			w.Header().Set("Retry-After", "60")
			writeError(r.Context(), w, http.StatusServiceUnavailable, "ranking_stale", "the published trust scores are stale")
			return
		}
		qualified := audience.Qualified
		if qualified.Status == readmodel.AudienceReady && qualified.ExpiresAt != nil {
			if remaining := int(time.Until(*qualified.ExpiresAt) / time.Second); remaining > 0 {
				qualifiedFollowers = qualified.Count
				ttl = min(ttl, remaining)
			}
		}
	}
	writeJSON(w, http.StatusOK, struct {
		openRankingScore
		TTL                int    `json:"ttl"`
		Followers          *int64 `json:"followers,omitempty"`
		Follows            *int64 `json:"follows,omitempty"`
		QualifiedFollowers *int64 `json:"qualified_followers,omitempty"`
	}{
		openRankingScore: openRankingScore{Pubkey: pubkey, Rank: score}, TTL: ttl,
		Followers: followers, Follows: follows, QualifiedFollowers: qualifiedFollowers,
	})
}

func (h Handlers) PostOpenRankingRank(w http.ResponseWriter, r *http.Request) {
	var req openRankingRequest
	if !decodeOpenRankingRequest(w, r, &req, openRankingAlgorithm) {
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
	scores, ttl, _ := h.openRankingScores(w, r, pubkeys)
	if ttl == 0 {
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
		TTL     int                `json:"ttl"`
	}{Results: results[:limit], TTL: ttl})
}

func (h Handlers) PostOpenRankingSearch(w http.ResponseWriter, r *http.Request) {
	var req openRankingRequest
	if !decodeOpenRankingRequest(w, r, &req, openRankingSearchAlgorithm) {
		return
	}
	var text string
	if err := json.Unmarshal(req.Query, &text); err != nil || strings.TrimSpace(text) == "" || utf8.RuneCountInString(text) > 512 {
		writeError(r.Context(), w, http.StatusUnprocessableEntity, "invalid_query", "query must contain between 1 and 512 characters")
		return
	}
	limit, ok := openRankingPageLimit(w, r, req.Limit)
	if !ok {
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), openRankingQueryBudget)
	defer cancel()
	rows, err := h.service.SearchIndexedProfiles(ctx, query.ProfileSearchParams{Query: text, Limit: limit})
	if r.Context().Err() != nil {
		return
	}
	if err != nil || ctx.Err() != nil {
		w.Header().Set("Retry-After", "1")
		writeError(r.Context(), w, http.StatusServiceUnavailable, "search_unavailable", "profile search is temporarily unavailable")
		return
	}
	results := make([]openRankingScore, 0, len(rows))
	for i, row := range rows {
		if isOpenRankingPubkey(row.Pubkey) {
			results = append(results, openRankingScore{Pubkey: row.Pubkey, Rank: float64(len(rows) - i)})
		}
	}
	writeJSON(w, http.StatusOK, struct {
		Results []openRankingScore `json:"results"`
	}{Results: results})
}

func (h Handlers) PostOpenRankingFollowers(w http.ResponseWriter, r *http.Request) {
	var req openRankingRequest
	if !decodeOpenRankingRequest(w, r, &req, openRankingAlgorithm) {
		return
	}
	var pubkey string
	if err := json.Unmarshal(req.Pubkey, &pubkey); err != nil || !isOpenRankingPubkey(pubkey) {
		writeError(r.Context(), w, http.StatusUnprocessableEntity, "invalid_pubkey", "pubkey must be 64 lowercase hexadecimal characters")
		return
	}
	limit, ok := openRankingPageLimit(w, r, req.Limit)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), openRankingQueryBudget)
	defer cancel()
	page, err := h.service.GetRankedFollowers(ctx, pubkey, limit, h.openRankingMaxScoreAge)
	if errors.Is(err, readmodel.ErrRankedFollowersBudget) {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "ranked_followers_budget", "the requested exact follower page exceeds the ranking budget")
		return
	}
	ttl := h.openRankingPublicationTTL(w, r, page.PublishedAt, page.Building, err)
	if ttl == 0 {
		return
	}
	if !page.Known {
		writeError(r.Context(), w, http.StatusNotFound, "not_found", "pubkey is outside the indexed follower audience")
		return
	}
	results := make([]openRankingScore, 0, len(page.Items))
	for _, item := range page.Items {
		results = append(results, openRankingScore{Pubkey: item.Pubkey, Rank: item.Score})
	}
	writeJSON(w, http.StatusOK, struct {
		Results []openRankingScore `json:"results"`
		Total   *int64             `json:"total,omitempty"`
		TTL     int                `json:"ttl"`
	}{Results: results, Total: page.Total, TTL: ttl})
}

func openRankingPageLimit(w http.ResponseWriter, r *http.Request, raw json.RawMessage) (int, bool) {
	if len(raw) == 0 {
		return 20, true
	}
	parsed, err := strconv.ParseUint(string(raw), 10, 64)
	if err != nil || parsed == 0 || parsed > openRankingPageMax {
		writeError(r.Context(), w, http.StatusUnprocessableEntity, "invalid_limit", "limit must be an integer between 1 and 100")
		return 0, false
	}
	return int(parsed), true
}

func decodeOpenRankingRequest(w http.ResponseWriter, r *http.Request, req *openRankingRequest, expectedAlgorithm string) bool {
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
		if err := json.Unmarshal(req.Algorithm, &algorithm); err != nil || algorithm != expectedAlgorithm {
			writeError(r.Context(), w, http.StatusUnprocessableEntity, "unsupported_algorithm", "only "+expectedAlgorithm+" is supported")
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

func openRankingTTL(publishedAt, now time.Time, maxAge time.Duration) int {
	remaining := publishedAt.Add(maxAge).Sub(now)
	if remaining < time.Second {
		return 0
	}
	return int(min(remaining, openRankingCacheHintMax) / time.Second)
}

func (h Handlers) openRankingScores(w http.ResponseWriter, r *http.Request, pubkeys []string) (map[string]float64, int, time.Time) {
	snapshot, err := h.service.GetTrustRankingSnapshot(r.Context(), pubkeys)
	ttl := h.openRankingPublicationTTL(w, r, snapshot.PublishedAt, snapshot.Building, err)
	if ttl == 0 {
		return nil, 0, time.Time{}
	}
	return snapshot.Scores, ttl, *snapshot.PublishedAt
}

func (h Handlers) openRankingPublicationTTL(w http.ResponseWriter, r *http.Request, publishedAt *time.Time, building bool, err error) int {
	ctx := r.Context()
	if ctx.Err() != nil {
		return 0
	}
	if err == nil && publishedAt != nil {
		if ttl := openRankingTTL(*publishedAt, time.Now(), h.openRankingMaxScoreAge); ttl > 0 {
			return ttl
		}
	}

	w.Header().Set("Retry-After", "60")
	switch {
	case err != nil:
		logging.WithRequestID(ctx, apiErrLog).Error("open_ranking_snapshot_unavailable", "error", err)
		writeError(ctx, w, http.StatusServiceUnavailable, "ranking_unavailable", "trust scores are temporarily unavailable")
	case publishedAt == nil && building:
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "building"})
	case publishedAt == nil:
		writeError(ctx, w, http.StatusServiceUnavailable, "ranking_unavailable", "trust scores have not been published")
	default:
		writeError(ctx, w, http.StatusServiceUnavailable, "ranking_stale", "the published trust scores are stale")
	}
	return 0
}
