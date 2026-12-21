package relaylookup

import (
	"context"
	"crypto/rand"
	"hash/maphash"
	"math/big"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

const (
	rankingSampleEvery      = 20
	rankingTrialInterval    = 5 * time.Second
	rankingMinSamples       = 20
	rankingMaxSamples       = 64
	rankingSampleLifetime   = 2 * time.Hour
	rankingMinGain          = .05
	rankingKeepGain         = .025
	rankingFailureMargin    = .05
	rankingDelayMargin      = .10
	rankingFreshnessMargin  = .025
	rankingRegistryLifetime = 30 * time.Minute
	rankingEvidenceSlots    = 16
	rankingEvidenceInterval = 30 * time.Second
)

type relayRanking struct {
	ctx context.Context
	mu  sync.Mutex
	// Separate experiments for exact events and replaceable profiles. Each
	// compares the last relay against the same leading relays.
	groups    map[string]*relayRankingGroup
	nextTrial time.Time
	seed      maphash.Seed
}

type relayRankingGroup struct {
	anchors    []string
	candidates []string
	samples    map[string][]relayRankingSample
	next       int
	preferred  string
	evidenceAt time.Time
}

type relayRankingSample struct {
	observed   time.Time
	cohort     uint64
	added      bool
	unresolved bool
	older      bool
	spent      float64 // fraction of the allowed latency budget
}

type relayRankingSummary struct {
	count      int
	gain       float64
	unresolved float64
	older      float64
	p95        float64
}

// EnableLookupRanking is called at startup for a registry-backed canary.
func (c *Client) EnableLookupRanking(ctx context.Context) {
	if c.optionalSlots != nil {
		c.ranking = &relayRanking{ctx: ctx, groups: make(map[string]*relayRankingGroup, 2), seed: maphash.MakeSeed()}
	}
}

// rankingPool keeps the leading positions as controls. Only relays in the
// current eligible registry snapshot may compete for the last position. An
// operator-supplied pool outside the registry stays on its configured order.
func (c *Client) rankingPool(relays []string, fanout int) ([]string, []string) {
	if fanout < 2 || fanout >= len(relays) {
		return nil, nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.registryRefreshedAt.IsZero() || c.now().Sub(c.registryRefreshedAt) > rankingRegistryLifetime {
		return nil, nil
	}
	anchors := slices.Clone(relays[:fanout-1])
	slices.Sort(anchors)
	// Keep the incumbent as a control even when it lacks a recent probe.
	// Only challengers with current health evidence can be promoted.
	candidates := []string{relays[fanout-1]}
	for _, relay := range relays[fanout:] {
		if slices.Contains(c.registryRelays, relay) {
			candidates = append(candidates, relay)
		}
	}
	return anchors, candidates
}

func (r *relayRanking) group(entity string, anchors, candidates []string) *relayRankingGroup {
	group := r.groups[entity]
	if group == nil || !slices.Equal(group.anchors, anchors) {
		reason := "control_set_reset"
		if group == nil {
			reason = "cohort_initialized"
		}
		metrics.IncLookupRelayEvaluation(entity, reason)
		group = &relayRankingGroup{anchors: anchors, samples: make(map[string][]relayRankingSample)}
		r.groups[entity] = group
	}
	if !slices.Equal(group.candidates, candidates) {
		group.evidenceAt = time.Time{}
		group.candidates = slices.Clone(candidates)
	}
	for relay := range group.samples {
		if !slices.Contains(candidates, relay) {
			delete(group.samples, relay)
		}
	}
	return group
}

func (c *Client) rankLookupRelays(entity string, relays []string, fanout int) []string {
	anchors, candidates := c.rankingPool(relays, fanout)
	if len(candidates) < 2 {
		metrics.SetLookupRelayRankingCandidates(entity, 0, 0)
		r := c.ranking
		r.mu.Lock()
		if group := r.groups[entity]; group != nil && !group.evidenceAt.IsZero() {
			group.evidenceAt = time.Time{}
			reportRankingEvidence(entity, nil, nil, time.Time{})
		}
		r.mu.Unlock()
		return relays
	}
	r := c.ranking
	r.mu.Lock()
	group := r.group(entity, anchors, candidates)
	previous := group.preferred
	now := c.now()
	chosen := group.choose(candidates, now)
	since := now.Add(-rankingSampleLifetime)
	ready := group.readyCandidates(candidates, since)
	if now.Sub(group.evidenceAt) >= rankingEvidenceInterval {
		reportRankingEvidence(entity, candidates, group.samples, since)
		group.evidenceAt = now
	}
	r.mu.Unlock()
	metrics.SetLookupRelayRankingCandidates(entity, len(candidates), ready)

	if chosen != previous && (chosen != candidates[0] || previous != "") {
		reason := "learned_higher_gain"
		if chosen == candidates[0] {
			reason = "returned_to_incumbent"
		}
		metrics.IncLookupRelayEvaluation(entity, reason)
		c.log.Info("fallback_relay_ranking_changed", "entity", entity, "relay", chosen,
			"probe_ranked_relay", candidates[0], "reason", reason)
	}

	if chosen == candidates[0] {
		return relays
	}
	ordered := slices.Clone(relays)
	i := slices.Index(ordered, chosen)
	ordered[fanout-1], ordered[i] = ordered[i], ordered[fanout-1]
	return ordered
}

func reportRankingEvidence(entity string, candidates []string, retained map[string][]relayRankingSample, since time.Time) {
	for position := range rankingEvidenceSlots {
		var count, unique int
		if position < len(candidates) {
			count, unique = countRankingEvidence(retained[candidates[position]], since)
		}
		metrics.SetLookupRelayRankingEvidence(entity, strconv.Itoa(position+1), count, unique)
	}
}

func countRankingEvidence(samples []relayRankingSample, since time.Time) (count, distinct int) {
	keys := make(map[uint64]struct{}, len(samples))
	for _, sample := range samples {
		if !sample.observed.Before(since) {
			count++
			keys[sample.cohort] = struct{}{}
		}
	}
	return count, len(keys)
}

func (g *relayRankingGroup) choose(candidates []string, now time.Time) string {
	baseline := candidates[0]
	freshSince := now.Add(-rankingSampleLifetime)
	base := summarizeRelaySamples(g.samples[baseline], freshSince)
	allowed := func(score relayRankingSummary) bool {
		return base.count >= rankingMinSamples && score.count >= rankingMinSamples &&
			score.unresolved <= base.unresolved+rankingFailureMargin &&
			score.older <= base.older+rankingFreshnessMargin && score.p95 <= base.p95+rankingDelayMargin
	}
	selected, best := baseline, base
	if g.preferred != baseline && slices.Contains(candidates, g.preferred) {
		score := summarizeRelaySamples(g.samples[g.preferred], freshSince)
		if allowed(score) && score.gain >= base.gain+rankingKeepGain {
			selected, best = g.preferred, score
		}
	}
	challenger, challengerScore := selected, best
	for _, relay := range candidates[1:] {
		score := summarizeRelaySamples(g.samples[relay], freshSince)
		if allowed(score) && score.gain > challengerScore.gain {
			challenger, challengerScore = relay, score
		}
	}
	if challenger != selected {
		margin := max(rankingMinGain, 2/float64(min(best.count, challengerScore.count)))
		if challengerScore.gain >= best.gain+margin {
			selected = challenger
		}
	}
	g.preferred = selected
	return selected
}

func (g *relayRankingGroup) readyCandidates(candidates []string, since time.Time) int {
	ready := 0
	for _, relay := range candidates {
		count := 0
		for _, sample := range g.samples[relay] {
			if !sample.observed.Before(since) {
				count++
			}
		}
		if count >= rankingMinSamples {
			ready++
		}
	}
	return ready
}

func summarizeRelaySamples(samples []relayRankingSample, since time.Time) relayRankingSummary {
	var summary relayRankingSummary
	var times [rankingMaxSamples]float64
	for _, sample := range samples {
		if sample.observed.Before(since) {
			continue
		}
		times[summary.count] = sample.spent
		summary.count++
		if sample.added {
			summary.gain++
		}
		if sample.unresolved {
			summary.unresolved++
		}
		if sample.older {
			summary.older++
		}
	}
	if summary.count > 0 {
		summary.gain /= float64(summary.count)
		summary.unresolved /= float64(summary.count)
		summary.older /= float64(summary.count)
		slices.Sort(times[:summary.count])
		summary.p95 = times[(95*summary.count+99)/100-1]
	}
	return summary
}

func (r *relayRanking) appendTrial(entity string, group *relayRankingGroup, relay string, sample relayRankingSample) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.groups[entity] != group || !slices.Contains(group.candidates, relay) {
		return
	}
	samples := group.samples[relay]
	if len(samples) >= rankingMaxSamples {
		copy(samples, samples[1:])
		samples = samples[:len(samples)-1]
	}
	group.samples[relay] = append(samples, sample)
}

func lookupEvaluationBudget(ctx context.Context, timeout time.Duration) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		return min(timeout, time.Until(deadline))
	}
	return timeout
}

// Sample completed primary lookups outside the request path. Counterpart
// relays get the same deadline, so early cancellation on a successful
// foreground read cannot turn an unobserved reply into a sampled miss.
func (c *Client) maybeEvaluateLookup(ctx context.Context, entity, key string, relays []string, budget time.Duration, routedByHint bool) {
	if c.ranking == nil || !isLookupKey(key) || readmodel.DirectLookupCaller(ctx, entity) == "" {
		return
	}
	metrics.IncLookupRelayEvaluation(entity, "opportunity")
	draw, err := rand.Int(rand.Reader, big.NewInt(rankingSampleEvery))
	if err != nil || draw.Sign() != 0 {
		return
	}
	metrics.IncLookupRelayEvaluation(entity, "sampled")
	switch {
	case budget <= 0:
		metrics.IncLookupRelayEvaluation(entity, "skip_budget")
	case routedByHint:
		metrics.IncLookupRelayEvaluation(entity, "skip_hint")
	case entity == "profile" && c.profileHedge:
		metrics.IncLookupRelayEvaluation(entity, "skip_hedge")
	default:
		c.evaluateEligibleLookup(entity, key, relays, budget)
	}
}

func isLookupKey(key string) bool {
	if len(key) != 64 {
		return false
	}
	for _, ch := range key {
		if !(ch >= '0' && ch <= '9') && !(ch >= 'a' && ch <= 'f') {
			return false
		}
	}
	return true
}
