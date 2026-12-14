package query

import (
	"fmt"
	"math"
	"testing"
	"time"
)

// The replay changes only the audience input to the current shared ranker.
// Unknown qualification contributes no audience weight. The alternate input
// is never persisted or returned as a public numeric count.
type profileQualityJudgment struct {
	profile   ProfileScoreInput
	qualified *int64
	relevance float64
}

func replayProfileQuality(query string, corpus []profileQualityJudgment, now time.Time, qualified bool) ([]ProfileScoreInput, float64) {
	inputs := make([]ProfileScoreInput, 0, len(corpus))
	judgments := make(map[string]float64, len(corpus))
	for _, item := range corpus {
		profile := item.profile
		if qualified {
			profile.FollowerCount = 0
			if item.qualified != nil {
				profile.FollowerCount = *item.qualified
			}
		}
		inputs = append(inputs, profile)
		judgments[profile.Pubkey] = item.relevance
	}
	rows := RankProfiles(query, inputs, RankOptions{Now: now})
	dcg := 0.0
	for i, row := range rows[:min(3, len(rows))] {
		dcg += (math.Exp2(judgments[row.Pubkey]) - 1) / math.Log2(float64(i+2))
	}
	return rows, dcg
}

func profileReplayCorpus(now time.Time) []profileQualityJudgment {
	legitimate, inflated, popular := int64(900), int64(2), int64(48_000)
	return []profileQualityJudgment{
		{ProfileScoreInput{Pubkey: "strong-prefix", Name: "Mara Collective", FollowerCount: 6_000_000}, &popular, 1},
		{ProfileScoreInput{Pubkey: "inflated-exact", Name: "Mara", FollowerCount: 300_000}, &inflated, 0},
		{ProfileScoreInput{Pubkey: "local-exact", Name: "Mara", NIP05: "mara@artists.example", FollowerCount: 1_300}, &legitimate, 3},
		{ProfileScoreInput{Pubkey: "new-exact", Name: "Mara", RecentActivityAt: now.Unix()}, nil, 2},
		{ProfileScoreInput{Pubkey: "other-community", Name: "Festival", About: "Mara ceremony", FollowerCount: 150}, nil, 1},
	}
}

func TestProfileQualityReplayResistsInflatedAudienceInsideLexicalTier(t *testing.T) {
	now := time.Unix(1_790_000_000, 0)
	corpus := profileReplayCorpus(now)
	legacy, legacyDCG := replayProfileQuality("mara", corpus, now, false)
	newRows, candidateDCG := replayProfileQuality("mara", corpus, now, true)
	if legacy[0].Pubkey != "inflated-exact" || newRows[0].Pubkey != "local-exact" {
		t.Fatalf("raw leading=%q qualified-input leading=%q", legacy[0].Pubkey, newRows[0].Pubkey)
	}
	if newRows[1].Pubkey != "new-exact" || candidateDCG <= legacyDCG {
		t.Fatalf("lexical fixture legacy DCG=%.3f qualified DCG=%.3f order=%v", legacyDCG, candidateDCG, profileIDs(newRows))
	}
	for i, row := range newRows {
		if row.Pubkey == "strong-prefix" && i < 3 {
			t.Fatal("popularity overrode a more exact tier")
		}
	}
	for _, useQualified := range []bool{false, true} {
		rows, _ := replayProfileQuality("mara@artists.example", corpus, now, useQualified)
		if rows[0].Pubkey != "local-exact" {
			t.Fatal("full NIP-05 text lost its exact tier")
		}
	}
	t.Logf("synthetic top-three DCG raw %.3f, qualified %.3f", legacyDCG, candidateDCG)
}

func BenchmarkProfileQualityReplay(b *testing.B) {
	now := time.Unix(1_790_000_000, 0)
	smallCorpus := profileReplayCorpus(now)
	corpus := make([]profileQualityJudgment, 0, 100)
	for i := range cap(corpus) {
		row := smallCorpus[i%len(smallCorpus)]
		row.profile.Pubkey = fmt.Sprintf("%s-%d", row.profile.Pubkey, i)
		corpus = append(corpus, row)
	}
	for _, qualified := range []bool{false, true} {
		b.Run(fmt.Sprintf("qualified=%t", qualified), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				replayProfileQuality("mara", corpus, now, qualified)
			}
		})
	}
}
