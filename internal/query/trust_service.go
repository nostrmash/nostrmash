package query

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// GetTrustSummary returns the product-facing trust signal for a pubkey.
// Unsupported trust-state capability returns ErrUnsupportedCapability so
// callers can omit the field rather than failing the parent request.
func (s Service) GetTrustSummary(ctx context.Context, pubkey string) (TrustSummary, error) {
	pubkey = strings.TrimSpace(pubkey)
	if pubkey == "" {
		return TrustSummary{}, fmt.Errorf("pubkey is required")
	}
	if s.capabilities.trust.state == nil {
		return TrustSummary{}, unsupportedCapabilityError("trust state")
	}
	state, err := s.GetTrustState(ctx, pubkey)
	if err != nil {
		if IsNotFound(err) {
			return TrustSummary{Tier: "unranked"}, nil
		}
		return TrustSummary{}, err
	}
	totalRanked, err := s.cachedRankedPubkeyCount(ctx)
	if err != nil {
		// Percentile is optional; degrade to hop/tier-only summary.
		totalRanked = 0
	}
	return TrustSummaryFromState(state, totalRanked), nil
}

func (s Service) cachedRankedPubkeyCount(ctx context.Context) (int64, error) {
	reader := s.capabilities.trust.rankedCount
	if reader == nil {
		return 0, unsupportedCapabilityError("ranked pubkey count")
	}
	cache := s.rankedPubkeyCountCache
	if cache != nil {
		cache.mu.Lock()
		if time.Now().Before(cache.expiresAt) {
			count := cache.count
			cache.mu.Unlock()
			return count, nil
		}
		cache.mu.Unlock()
	}
	count, err := reader.CountRankedPubkeys(ctx)
	if err != nil {
		return 0, err
	}
	if cache != nil {
		cache.mu.Lock()
		cache.count = count
		cache.expiresAt = time.Now().Add(rankedPubkeyCountCacheTTL)
		cache.mu.Unlock()
	}
	return count, nil
}

func (s Service) GetTrustState(ctx context.Context, pubkey string) (TrustState, error) {
	pubkey = strings.TrimSpace(pubkey)
	if pubkey == "" {
		return TrustState{}, fmt.Errorf("pubkey is required")
	}
	reader := s.capabilities.trust.state
	if reader == nil {
		return TrustState{}, unsupportedCapabilityError("trust state")
	}
	row, err := reader.GetTrustState(ctx, pubkey)
	if err != nil {
		return TrustState{}, err
	}
	return trustStateFromStore(row), nil
}

func (s Service) GetTrustStates(ctx context.Context, pubkeys []string) (map[string]TrustState, error) {
	normalized := normalizeUniqueStrings(pubkeys)
	if len(normalized) == 0 {
		return map[string]TrustState{}, nil
	}
	reader := s.capabilities.trust.state
	if reader == nil {
		return nil, unsupportedCapabilityError("trust state")
	}
	rows, err := reader.GetTrustStates(ctx, normalized)
	if err != nil {
		return nil, err
	}
	out := make(map[string]TrustState, len(normalized))
	for _, pubkey := range normalized {
		row, ok := rows[pubkey]
		if !ok {
			out[pubkey] = TrustState{
				Pubkey:    pubkey,
				Tier:      "unknown",
				HopBucket: "unknown",
			}
			continue
		}
		out[pubkey] = trustStateFromStore(row)
	}
	return out, nil
}

// PersonalizedTrustRanker computes viewer-scoped trust rankings. Implemented by
// internal/trust.PersonalizedRanker; optional so deployments without the
// capability degrade cleanly.
type PersonalizedTrustRanker interface {
	GetRanking(ctx context.Context, viewerPubkey string, limit int) ([]PersonalizedTrustScore, error)
}

// PersonalizedTrustScore is the query-layer DTO for viewer-scoped trust ranks.
type PersonalizedTrustScore struct {
	Pubkey string
	Score  float64
	Rank   int64
	RunID  int64
	Source string // "personalized" | "global_fallback"
}

// GetPersonalizedTrustRanking returns a viewer-scoped trust ranking when the
// optional personalized ranker is wired. It is not attached to any HTTP route
// yet — callers opt in explicitly.
func (s Service) GetPersonalizedTrustRanking(ctx context.Context, viewerPubkey string, limit int) ([]PersonalizedTrustScore, error) {
	viewerPubkey = strings.TrimSpace(viewerPubkey)
	if viewerPubkey == "" {
		return nil, fmt.Errorf("viewer pubkey is required")
	}
	if s.personalizedTrust == nil {
		return nil, unsupportedCapabilityError("personalized trust ranking")
	}
	return s.personalizedTrust.GetRanking(ctx, viewerPubkey, limit)
}

func (s Service) GetTrustRankingSnapshot(ctx context.Context, pubkeys []string) (readmodel.TrustRankingSnapshot, error) {
	reader := s.capabilities.trust.ranking
	if reader == nil {
		return readmodel.TrustRankingSnapshot{}, unsupportedCapabilityError("trust ranking snapshot")
	}
	return reader.GetTrustRankingSnapshot(ctx, pubkeys)
}

func (s Service) GetTrustScore(ctx context.Context, pubkey string) (TrustScore, error) {
	pubkey = strings.TrimSpace(pubkey)
	if pubkey == "" {
		return TrustScore{}, fmt.Errorf("pubkey is required")
	}
	reader := s.capabilities.trust.score
	if reader == nil {
		return TrustScore{}, unsupportedCapabilityError("trust score")
	}
	score, err := reader.GetTrustScore(ctx, pubkey)
	if err != nil {
		return TrustScore{}, err
	}
	return trustScoreFromStore(score), nil
}

func (s Service) ListTopTrustedPubkeys(ctx context.Context, limit int) ([]TrustScore, error) {
	if limit <= 0 {
		limit = 50
	}
	reader := s.capabilities.trust.topPubkeys
	if reader == nil {
		return nil, unsupportedCapabilityError("top trusted pubkeys")
	}
	rows, err := reader.ListTopTrustedPubkeys(ctx, limit)
	if err != nil {
		return nil, err
	}
	return mapSlice(rows, trustScoreFromStore), nil
}

func (s Service) GetTrustRun(ctx context.Context, runID int64) (TrustRun, error) {
	if runID <= 0 {
		return TrustRun{}, fmt.Errorf("run id must be > 0")
	}
	reader := s.capabilities.trust.run
	if reader == nil {
		return TrustRun{}, unsupportedCapabilityError("trust run")
	}
	row, err := reader.GetTrustRun(ctx, runID)
	if err != nil {
		return TrustRun{}, err
	}
	return trustRunFromStore(row), nil
}

func (s Service) ListTrustRuns(ctx context.Context, limit int) ([]TrustRun, error) {
	if limit <= 0 {
		limit = 50
	}
	reader := s.capabilities.trust.runs
	if reader == nil {
		return nil, unsupportedCapabilityError("trust runs")
	}
	rows, err := reader.ListTrustRuns(ctx, limit)
	if err != nil {
		return nil, err
	}
	return mapSlice(rows, trustRunFromStore), nil
}

func (s Service) IsTrustedAuthor(ctx context.Context, pubkey string, policy TrustQualificationPolicy) (bool, error) {
	pubkey = strings.TrimSpace(pubkey)
	if pubkey == "" {
		return false, fmt.Errorf("pubkey is required")
	}
	reader := s.capabilities.trust.qualification
	if reader == nil {
		return false, unsupportedCapabilityError("trust qualification")
	}
	return reader.IsTrustedAuthor(ctx, pubkey, trustQualificationPolicyToStore(policy))
}

func (s Service) GetTrustQualification(
	ctx context.Context,
	pubkeys []string,
	policy TrustQualificationPolicy,
) (map[string]TrustQualification, error) {
	normalized := normalizeUniqueStrings(pubkeys)
	if len(normalized) == 0 {
		return map[string]TrustQualification{}, nil
	}
	if reader := s.capabilities.trust.state; reader != nil {
		states, err := reader.GetTrustStates(ctx, normalized)
		if err == nil {
			out := make(map[string]TrustQualification, len(normalized))
			for _, pubkey := range normalized {
				state, ok := states[pubkey]
				if !ok {
					out[pubkey] = trustQualificationFromState(TrustState{
						Pubkey:    pubkey,
						Tier:      "unknown",
						HopBucket: "unknown",
					}, policy)
					continue
				}
				out[pubkey] = trustQualificationFromState(trustStateFromStore(state), policy)
			}
			return out, nil
		}
	}
	reader := s.capabilities.trust.qualification
	if reader == nil {
		return nil, unsupportedCapabilityError("trust qualification")
	}
	rows, err := reader.GetTrustQualifications(ctx, normalized, trustQualificationPolicyToStore(policy))
	if err != nil {
		return nil, err
	}
	out := make(map[string]TrustQualification, len(normalized))
	for _, pubkey := range normalized {
		if row, ok := rows[pubkey]; ok {
			out[pubkey] = trustQualificationFromStore(row)
			continue
		}
		out[pubkey] = TrustQualification{Pubkey: pubkey}
	}
	return out, nil
}

func trustQualificationFromState(state TrustState, policy TrustQualificationPolicy) TrustQualification {
	policy = normalizeTrustPolicy(policy)
	return TrustQualification{
		Pubkey:       state.Pubkey,
		Trusted:      trustStateTrusted(state, policy),
		IsSeed:       state.IsSeed,
		DistanceHops: state.HopDistance,
		Score:        state.Score,
		Rank:         state.Rank,
		SourceRunID:  state.GenerationID,
	}
}

func normalizeTrustPolicy(policy TrustQualificationPolicy) TrustQualificationPolicy {
	if policy.MaxHops < 0 {
		policy.MaxHops = 0
	}
	if policy.MinimumScore < 0 {
		policy.MinimumScore = 0
	}
	return policy
}

func trustStateTrusted(state TrustState, policy TrustQualificationPolicy) bool {
	if !state.Qualified {
		return false
	}
	if state.HopDistance != nil && policy.MaxHops > 0 && *state.HopDistance > policy.MaxHops {
		return false
	}
	if policy.MinimumScore > 0 {
		if state.Score == nil || *state.Score < policy.MinimumScore {
			return false
		}
	}
	return true
}
