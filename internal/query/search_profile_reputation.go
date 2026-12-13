package query

import (
	"context"
	"strings"
)

const profileSuggestionRankLimit = 100

type freshPublishedTrustRankReader interface {
	GetFreshPublishedTrustRanks(context.Context, []string) (map[string]int64, error)
}

// UsesProfileSuggestionReputation reports whether the opt-in suggestion policy
// can apply to this request. Profile pages retain their existing offset order.
func (s Service) UsesProfileSuggestionReputation(query, sort string) bool {
	if !s.profileSuggestionReputation || sort != "relevant" || strings.Contains(query, "@") {
		return false
	}
	normalized := normalizeProfileSearchQuery(query)
	return normalized.NormalizedQuery != "" && normalized.CanonicalIdentifier == ""
}

func (s Service) loadProfileSuggestionRanks(ctx context.Context, inputs []ProfileScoreInput) map[string]int64 {
	reader, ok := s.reader.(freshPublishedTrustRankReader)
	if !ok || len(inputs) > profileSuggestionRankLimit {
		return nil
	}
	keys := make([]string, 0, len(inputs))
	for _, profile := range inputs {
		if profile.Pubkey != "" {
			keys = append(keys, profile.Pubkey)
		}
	}
	if len(keys) < 2 {
		return nil
	}
	lookupCtx, cancel := context.WithTimeout(ctx, signalLookupBudget)
	defer cancel()
	ranks, err := reader.GetFreshPublishedTrustRanks(lookupCtx, keys)
	if err != nil {
		return nil
	}
	return ranks
}
