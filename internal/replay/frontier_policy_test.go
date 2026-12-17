package replay

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"testing"
)

const (
	frontierReplayMaxBytes = 8 << 20
	frontierNewList        = "new_valid_list"
	frontierUnchanged      = "complete_unchanged"
	frontierFailed         = "failed"
)

var frontierLanes = []string{"discovery", "refresh", "retry"}

type frontierReplayCandidate struct {
	Author         string   `json:"author"`
	Cohort         string   `json:"cohort"`
	Lane           string   `json:"lane"`
	Due            int      `json:"due"`
	CrawlHop       int      `json:"crawl_hop"`
	GenuineHop     *int     `json:"genuine_hop"`
	SeedRankBand   bool     `json:"seed_rank_band"`
	GlobalRankBand bool     `json:"global_rank_band"`
	SupportGroups  []string `json:"support_groups"`
	LegacyAudience int      `json:"legacy_audience"`
	Synthetic      bool     `json:"synthetic_admission"`
	Spam           bool     `json:"spam"`
	KnownOutcome   string   `json:"known_outcome"`
}

type frontierReplayCycle struct {
	Sequence   int                       `json:"sequence"`
	Complete   bool                      `json:"complete"`
	Candidates []frontierReplayCandidate `json:"candidates"`
}

type frontierReplayInput struct {
	AuthorBudget int                   `json:"author_budget"`
	Cycles       []frontierReplayCycle `json:"cycles"`
}

type frontierPriority struct {
	strength, streak, residence int
	promoted, explore           bool
	lastComplete                int
}

func (p frontierPriority) evaluate(c frontierReplayCandidate, complete bool, run int) frontierPriority {
	if c.Spam {
		return frontierPriority{lastComplete: run}
	}
	if !complete {
		return p
	}
	if p.lastComplete != run-1 {
		p.streak = 0
	}
	p.lastComplete = run
	p.strength = frontierEvidenceStrength(c)
	p.explore = c.GenuineHop == nil || *c.GenuineHop > 2 || !c.SeedRankBand
	switch {
	case p.promoted:
		p.residence++
		if p.strength <= 3 {
			p.streak++
		} else {
			p.streak = 0
		}
		if p.streak >= 2 && p.residence >= 2 {
			p.promoted, p.streak, p.residence = false, 0, 0
		}
	case p.strength >= 5:
		p.streak++
		if p.streak >= 2 {
			p.promoted, p.streak = true, 0
		}
	default:
		p.streak = 0
	}
	return p
}

func frontierEvidenceStrength(c frontierReplayCandidate) int {
	var score int
	if c.GenuineHop != nil {
		score++
		if *c.GenuineHop <= 2 {
			score++
		}
	}
	if c.SeedRankBand {
		score += 2
	}
	if c.GlobalRankBand {
		score++
	}
	// The input supplies a grouping of supportive prior voters. Unknown
	// paths share one group and every group contributes at most one vote
	// to this scheduling score.
	groups := make(map[string]struct{}, len(c.SupportGroups))
	for _, group := range c.SupportGroups {
		groups[group] = struct{}{}
	}
	return score + min(2, len(groups))
}

type frontierWork struct {
	author, lane string
	due          int
}

func (c frontierReplayCandidate) work() frontierWork {
	return frontierWork{author: c.Author, lane: c.Lane, due: c.Due}
}

type frontierReplayStats struct {
	Selected          int
	Known             int
	NewLists          int
	SpamSelected      int
	SyntheticSelected int
	OldestUnserved    int
}

type frontierReplayResult struct {
	Policy   string
	ByLane   map[string]frontierReplayStats
	ByCohort map[string]frontierReplayStats
	Promoted int
	Demoted  int
}

func observeFrontier(stats map[string]frontierReplayStats, name string, c frontierReplayCandidate, selected bool, sequence int) {
	result := stats[name]
	if selected {
		result.Selected++
		if c.Spam {
			result.SpamSelected++
		}
		if c.Synthetic {
			result.SyntheticSelected++
		}
		if c.KnownOutcome != "" {
			result.Known++
		}
		if c.KnownOutcome == frontierNewList {
			result.NewLists++
		}
	} else {
		result.OldestUnserved = max(result.OldestUnserved, sequence-c.Due)
	}
	stats[name] = result
}

func replayFrontier(in frontierReplayInput, policy string) frontierReplayResult {
	out := frontierReplayResult{
		Policy: policy, ByLane: make(map[string]frontierReplayStats), ByCohort: make(map[string]frontierReplayStats),
	}
	priority := make(map[string]frontierPriority)
	attempted := make(map[frontierWork]bool)
	completed := 0
	for i, cycle := range in.Cycles {
		if cycle.Complete {
			completed++
		}
		due := make([]frontierReplayCandidate, 0, len(cycle.Candidates))
		for _, c := range cycle.Candidates {
			if policy == "candidate" {
				previous, known := priority[c.Author]
				if !known {
					previous.explore = true
				}
				next := previous.evaluate(c, cycle.Complete, completed)
				if next.promoted && !previous.promoted {
					out.Promoted++
				}
				if !next.promoted && previous.promoted {
					out.Demoted++
				}
				priority[c.Author] = next
			}
			if c.Due <= cycle.Sequence && !attempted[c.work()] {
				due = append(due, c)
			}
		}
		slices.SortFunc(due, func(a, b frontierReplayCandidate) int {
			if order := cmp.Compare(a.Due, b.Due); order != 0 {
				return order
			}
			if order := cmp.Compare(a.CrawlHop, b.CrawlHop); order != 0 {
				return order
			}
			return cmp.Compare(a.Author, b.Author)
		})

		selected := selectFrontierWork(due, priority, policy, in.AuthorBudget, i)
		for _, c := range due {
			chosen := selected[c.work()]
			observeFrontier(out.ByLane, c.Lane, c, chosen, cycle.Sequence)
			observeFrontier(out.ByCohort, c.Cohort, c, chosen, cycle.Sequence)
			if chosen {
				attempted[c.work()] = true
			}
		}
	}
	return out
}

func selectFrontierWork(due []frontierReplayCandidate, priority map[string]frontierPriority, policy string, budget, cycle int) map[frontierWork]bool {
	picked := make(map[frontierWork]bool, min(budget, len(due)))
	take := func(lane string, limit int, match func(frontierReplayCandidate) bool) {
		remaining := min(limit, budget-len(picked))
		for _, c := range due {
			if remaining <= 0 {
				break
			}
			work := c.work()
			if (lane == "" || c.Lane == lane) && !picked[work] && match(c) {
				picked[work] = true
				remaining--
			}
		}
	}
	all := func(frontierReplayCandidate) bool { return true }
	for i := range frontierLanes {
		lane := frontierLanes[(cycle+i)%len(frontierLanes)]
		laneBudget := max(1, budget/len(frontierLanes))
		if lane == "discovery" && policy != "fifo" && budget > len(picked) {
			before := len(picked)
			if policy == "candidate" {
				// Oldest-due rotation provides one discovery slot for
				// underrepresented authors when they are waiting.
				take(lane, 1, func(c frontierReplayCandidate) bool {
					p := priority[c.Author]
					return !c.Spam && p.explore && !p.promoted
				})
				// Only the discovery lane changes. Rank bands and support
				// can order its spare quota without affecting other lanes.
				for score := 7; score >= 0; score-- {
					take(lane, laneBudget-(len(picked)-before), func(c frontierReplayCandidate) bool {
						return priority[c.Author].promoted && priority[c.Author].strength == score
					})
				}
			} else {
				take(lane, laneBudget, func(c frontierReplayCandidate) bool { return c.LegacyAudience >= 1000 })
			}
			laneBudget -= len(picked) - before
		}
		take(lane, laneBudget, all)
	}
	take("", budget-len(picked), all)
	return picked
}

func validateFrontierReplay(in frontierReplayInput) error {
	if in.AuthorBudget < 1 || in.AuthorBudget > 1000 || len(in.Cycles) == 0 || len(in.Cycles) > 128 {
		return fmt.Errorf("expected 1–128 cycles and an author budget of 1–1000")
	}
	for i, cycle := range in.Cycles {
		if i > 0 && cycle.Sequence <= in.Cycles[i-1].Sequence || cycle.Sequence < 0 || len(cycle.Candidates) > 5000 {
			return fmt.Errorf("cycle %d must be in sequence order and have at most 5,000 candidates", i)
		}
		seen := make(map[string]bool, len(cycle.Candidates))
		for _, c := range cycle.Candidates {
			if c.Author == "" || seen[c.Author] || c.Cohort == "" || !slices.Contains(frontierLanes, c.Lane) ||
				c.Due < 0 || c.CrawlHop < 0 || c.LegacyAudience < 0 || c.GenuineHop != nil && *c.GenuineHop < 0 || len(c.SupportGroups) > 64 {
				return fmt.Errorf("invalid or duplicate candidate in cycle %d", i)
			}
			seen[c.Author] = true
			switch c.KnownOutcome {
			case "", frontierNewList, frontierUnchanged, frontierFailed:
			default:
				return fmt.Errorf("unexpected outcome in cycle %d", i)
			}
		}
	}
	return nil
}

// Provide a separately authorized bounded recorded fixture to replay scheduling
// with actual observed outcomes. The run makes no relay or database requests.
func TestFrontierPolicyReplayRecorded(t *testing.T) {
	path := os.Getenv("NOSTRMASH_FRONTIER_REPLAY_FILE")
	if path == "" {
		t.Skip("set NOSTRMASH_FRONTIER_REPLAY_FILE to replay a recorded cohort")
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	input, err := io.ReadAll(io.LimitReader(file, frontierReplayMaxBytes+1))
	if err != nil {
		t.Fatal(err)
	}
	if len(input) > frontierReplayMaxBytes {
		t.Fatal("frontier replay fixture exceeds 8 MiB")
	}
	var in frontierReplayInput
	dec := json.NewDecoder(bytes.NewReader(input))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		t.Fatal(err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		t.Fatal("expected one frontier replay object")
	}
	if err := validateFrontierReplay(in); err != nil {
		t.Fatal(err)
	}
	for _, policy := range []string{"fifo", "large_audience", "candidate"} {
		raw, err := json.Marshal(replayFrontier(in, policy))
		if err != nil {
			t.Fatal(err)
		}
		t.Log(string(raw))
	}
}

func TestFrontierPolicyHysteresis(t *testing.T) {
	one := 1
	strong := frontierReplayCandidate{GenuineHop: &one, SeedRankBand: true, SupportGroups: []string{"single-bridge"}}
	medium := frontierReplayCandidate{GenuineHop: &one, SeedRankBand: true}
	manufactured := frontierReplayCandidate{
		Synthetic: true, LegacyAudience: 50000, GlobalRankBand: true, SupportGroups: []string{"same-path", "same-path", "same-path"},
	}
	if got := frontierEvidenceStrength(strong); got != 5 {
		t.Fatalf("seed reachability and a single bridge scored %d, want 5", got)
	}
	if got := frontierEvidenceStrength(manufactured); got != 2 {
		t.Fatalf("audience size, synthetic admission or repeated support minted extra priority: %d", got)
	}

	p := frontierPriority{}.evaluate(strong, true, 1)
	if p.promoted || p.streak != 1 {
		t.Fatalf("premature promotion: %+v", p)
	}
	if got := p.evaluate(manufactured, false, 1); got != p {
		t.Fatalf("incomplete generation changed priority: %+v", got)
	}
	if got := p.evaluate(strong, true, 3); got.promoted || got.streak != 1 {
		t.Fatalf("missing complete evidence failed to break streak: %+v", got)
	}
	p = p.evaluate(strong, true, 2)
	if !p.promoted {
		t.Fatalf("single-bridge candidate failed to promote after two runs: %+v", p)
	}
	p = p.evaluate(medium, true, 3)
	if !p.promoted || p.streak != 0 {
		t.Fatalf("hysteresis band should hold the promoted state: %+v", p)
	}
	p = p.evaluate(manufactured, true, 4)
	if !p.promoted || p.streak != 1 {
		t.Fatalf("single weak observation demoted a stable candidate: %+v", p)
	}
	if got := p.evaluate(manufactured, true, 5); got.promoted {
		t.Fatalf("weak independent evidence sustained priority: %+v", got)
	}
	strong.Spam = true
	if got := p.evaluate(strong, false, 4); got.promoted || got.explore {
		t.Fatalf("moderation failed to remove priority promptly during incomplete run: %+v", got)
	}
	strong.Spam = false
	p = p.evaluate(frontierReplayCandidate{Spam: true}, false, 4).evaluate(strong, true, 5)
	if p.promoted || p.streak != 1 {
		t.Fatalf("promotion resumed without its minimum dwell: %+v", p)
	}
}

func TestFrontierPolicyReplayEqualBudget(t *testing.T) {
	one := 1
	in := frontierReplayInput{AuthorBudget: 6}
	for i := 1; i <= 5; i++ {
		cycle := frontierReplayCycle{Sequence: i, Complete: i != 3}
		for j := 0; j < 20; j++ {
			// Stable, shallow incumbent backlog which wins oldest-due ties.
			cycle.Candidates = append(cycle.Candidates, frontierReplayCandidate{
				Author: fmt.Sprintf("incumbent-%02d", j), Cohort: "incumbent", Lane: "discovery", Due: 0,
				GenuineHop: &one, SeedRankBand: true, KnownOutcome: frontierUnchanged,
			})
		}
		for j := 0; j < 4; j++ {
			cycle.Candidates = append(cycle.Candidates, frontierReplayCandidate{
				Author: fmt.Sprintf("isolated-%d", j), Cohort: "isolated", Lane: "discovery", Due: 0,
				CrawlHop: 4, KnownOutcome: frontierNewList,
			})
		}
		// The single-bridge account is observed before it becomes due. Its
		// synthetic counterpart has popularity without eligible support.
		cycle.Candidates = append(cycle.Candidates,
			frontierReplayCandidate{Author: "bridge", Cohort: "bridge", Lane: "discovery", Due: 2, CrawlHop: 3, GenuineHop: &one, SeedRankBand: true, SupportGroups: []string{"bridge"}, KnownOutcome: frontierNewList},
			frontierReplayCandidate{Author: "synthetic", Cohort: "synthetic", Lane: "discovery", Due: 2, CrawlHop: 3, Synthetic: true, LegacyAudience: 9000},
			frontierReplayCandidate{Author: "spam", Cohort: "spam", Lane: "discovery", Due: 2, CrawlHop: 1, Synthetic: true, LegacyAudience: 9000, Spam: true, KnownOutcome: frontierFailed},
		)
		for _, lane := range []string{"refresh", "retry"} {
			for j := 0; j < 2; j++ {
				cycle.Candidates = append(cycle.Candidates, frontierReplayCandidate{
					Author: fmt.Sprintf("%s-%02d", lane, j), Cohort: "incumbent", Lane: lane, Due: i, KnownOutcome: frontierUnchanged,
				})
			}
		}
		in.Cycles = append(in.Cycles, cycle)
	}
	if err := validateFrontierReplay(in); err != nil {
		t.Fatal(err)
	}
	fifo, audience, proposed := replayFrontier(in, "fifo"), replayFrontier(in, "large_audience"), replayFrontier(in, "candidate")
	for _, out := range []frontierReplayResult{fifo, audience, proposed} {
		t.Logf("%s: lanes %+v cohorts %+v promoted %d demoted %d", out.Policy, out.ByLane, out.ByCohort, out.Promoted, out.Demoted)
		for _, lane := range frontierLanes {
			if got := out.ByLane[lane].Selected; got != 10 {
				t.Fatalf("%s %s selected %d authors, expected same lane budget of 10", out.Policy, lane, got)
			}
		}
	}
	if fifo.ByCohort["isolated"].Selected != 0 || proposed.ByCohort["isolated"].Selected != 4 ||
		proposed.ByCohort["bridge"].Selected != 1 || proposed.ByCohort["spam"].Selected != 0 ||
		audience.ByCohort["spam"].Selected != 1 || audience.ByCohort["synthetic"].Known != 0 ||
		proposed.ByLane["discovery"].NewLists != 5 {
		t.Fatal("fixture did not demonstrate isolated progress, independent support, and moderation under an equal budget")
	}
	for i := range in.Cycles {
		slices.Reverse(in.Cycles[i].Candidates)
	}
	reordered, err := json.Marshal(replayFrontier(in, "candidate"))
	if err != nil {
		t.Fatal(err)
	}
	original, err := json.Marshal(proposed)
	if err != nil || !bytes.Equal(original, reordered) {
		t.Fatalf("candidate ordering depends on fixture row order: %s vs %s (%v)", original, reordered, err)
	}
}
