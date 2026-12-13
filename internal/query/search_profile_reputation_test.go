package query

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

type suggestionPublishedRankReader struct {
	fakeReader
	loadRanks func([]string) (map[string]int64, error)
}

func (r suggestionPublishedRankReader) GetFreshPublishedTrustRanks(_ context.Context, keys []string) (map[string]int64, error) {
	return r.loadRanks(keys)
}

func TestProfileSuggestionReputationSharesMeiliCandidatesAndFallsBack(t *testing.T) {
	const first, second = "engine-first", "engine-second"
	reader := suggestionPublishedRankReader{loadRanks: func(keys []string) (map[string]int64, error) {
		if len(keys) != 2 || keys[0] != first || keys[1] != second {
			t.Fatalf("rank inputs = %v", keys)
		}
		return map[string]int64{second: 1}, nil
	}}
	options := ServiceOptions{
		SearchRankingTrustMode:      "open",
		ProfileSuggestionReputation: true,
		MeilisearchSearcher: fakeMeiliSearcher{
			searchProfilesFn: func(context.Context, string, string, int, int) ([]Profile, error) {
				return []Profile{
					{Pubkey: first, ProfileJSON: json.RawMessage(`{"name":"Mosaico Radio"}`)},
					{Pubkey: second, ProfileJSON: json.RawMessage(`{"name":"Mosaico Radio"}`)},
				}, nil
			},
		},
	}
	params := SuggestionParams{Query: "Mosaico Radio", Limit: 1, SkipNotes: true}
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{name: "published rank changes the selected result", want: second},
		{name: "rank read failure preserves ordinary selection", err: errors.New("ranking snapshot unavailable"), want: first},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := reader
			if tc.err != nil {
				r.loadRanks = func([]string) (map[string]int64, error) { return nil, tc.err }
			}
			svc := mustNewServiceWithOptions(t, r, options)
			result, err := svc.SearchSuggestionsPrepared(t.Context(), params)
			if err != nil || len(result.Profiles) != 1 || result.Profiles[0].Pubkey != tc.want {
				t.Fatalf("suggestions = %+v/%v, want %s", result.Profiles, err, tc.want)
			}
		})
	}
}
