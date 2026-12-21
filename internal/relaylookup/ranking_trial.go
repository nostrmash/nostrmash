package relaylookup

import (
	"context"
	"hash/maphash"
	"slices"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type lookupTrialReply struct {
	hit      bool
	complete bool
	elapsed  time.Duration
	versions []observedProfileVersion
}

type observedProfileVersion struct {
	created int64
	arrived time.Duration
}

func (c *Client) evaluateEligibleLookup(entity, key string, relays []string, budget time.Duration) {
	if c.ranking.ctx.Err() != nil {
		return
	}
	anchors, candidates := c.rankingPool(relays, c.maxFanout)
	if len(candidates) < 2 {
		metrics.IncLookupRelayEvaluation(entity, "skip_pool")
		return
	}
	healthy := c.readyRelays(relays)
	for _, anchor := range anchors {
		if !slices.Contains(healthy, anchor) {
			metrics.IncLookupRelayEvaluation(entity, "skip_control_cooldown")
			return
		}
	}
	r := c.ranking
	r.mu.Lock()
	defer r.mu.Unlock()
	now := c.now()
	if now.Before(r.nextTrial) {
		metrics.IncLookupRelayEvaluation(entity, "skip_rate")
		return
	}
	group := r.group(entity, anchors, candidates)
	// Rotate through the incumbent and challengers under identical controls.
	// Keep the trial order independent of the latest probe ordering.
	slices.Sort(candidates)
	var candidate string
	next := group.next
	for range candidates {
		next %= len(candidates)
		url := candidates[next]
		next++
		if slices.Contains(healthy, url) {
			candidate = url
			break
		}
	}
	if candidate == "" {
		metrics.IncLookupRelayEvaluation(entity, "skip_candidate_cooldown")
		return
	}
	ctx := readmodel.WithFallbackSurface(r.ctx, readmodel.FallbackRelayEvaluation)
	release, err := c.reserveLookup(ctx, entity)
	if err != nil {
		metrics.IncLookupRelayEvaluation(entity, "shed")
		return
	}
	group.next = next
	r.nextTrial = now.Add(rankingTrialInterval)
	metrics.IncLookupRelayEvaluation(entity, "started")
	go c.evaluateLookup(ctx, entity, key, anchors, candidate, budget, group, release)
}

func (c *Client) evaluateLookup(parent context.Context, entity, key string, anchors []string, candidate string, budget time.Duration, group *relayRankingGroup, release func()) {
	defer release()
	started := time.Now()
	ctx, cancel := context.WithDeadline(parent, started.Add(budget))
	defer cancel()
	profiles := entity == "profile"
	keys := []string{key}
	filter := map[string]any{"ids": keys}
	if profiles {
		filter = map[string]any{"authors": keys, "kinds": []int{0}, "limit": 2}
	}
	targets := newLookupTargets(keys, profiles)

	relays := append(slices.Clone(anchors), candidate)
	replies := make([]lookupTrialReply, len(relays))
	var wg sync.WaitGroup
	for i, url := range relays {
		wg.Go(func() {
			replies[i] = c.readTrialRelay(ctx, entity, url, filter, targets, started)
		})
	}
	wg.Wait()
	// Server shutdown is not a failure of a participating relay.
	if parent.Err() != nil {
		metrics.IncLookupRelayEvaluation(entity, "trial_canceled")
		return
	}
	metrics.IncLookupRelayEvaluation(entity, "completed")

	control := replies[:len(anchors)]
	reply := replies[len(anchors)]
	sample := relayRankingSample{
		observed: c.now(), cohort: maphash.String(c.ranking.seed, key), unresolved: !reply.hit && !reply.complete,
		spent: max(0, min(float64(reply.elapsed)/float64(budget), 1)),
	}
	controlUnresolved := slices.ContainsFunc(control, func(result lookupTrialReply) bool {
		return !result.hit && !result.complete
	})
	if controlUnresolved {
		metrics.IncLookupRelayEvaluation(entity, "control_unresolved")
	}
	if profiles {
		freshSince := started.Add(-profileRefreshMetadataAge).Unix()
		sample.added, sample.older = compareProfileTrial(control, replies, budget, freshSince)
		window := trialProfileWindow(replies, budget, freshSince)
		if _, found := latestTrialProfile(replies, window); found {
			metrics.ObserveLookupRelayTrialUsable(entity, window)
		}
	} else {
		sample.added = addsExactEvent(control, reply)
		var usable time.Duration
		for _, contributing := range replies {
			if contributing.hit && (usable == 0 || contributing.elapsed < usable) {
				usable = contributing.elapsed
			}
		}
		if usable > 0 {
			metrics.ObserveLookupRelayTrialUsable(entity, usable)
		}
	}
	if sample.added {
		result := "coverage_gain"
		if controlUnresolved {
			result = "control_compensation"
		}
		metrics.IncLookupRelayEvaluation(entity, result)
	}
	c.ranking.appendTrial(entity, group, candidate, sample)
	switch {
	case sample.added:
		metrics.IncLookupRelayEvaluation(entity, "added")
	case sample.older:
		metrics.IncLookupRelayEvaluation(entity, "older")
	case sample.unresolved:
		metrics.IncLookupRelayEvaluation(entity, "unresolved")
	default:
		metrics.IncLookupRelayEvaluation(entity, "unchanged")
	}
}

func (c *Client) readTrialRelay(ctx context.Context, entity, url string, filter map[string]any, targets *lookupTargets, started time.Time) (reply lookupTrialReply) {
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer func() {
		if failure := recover(); failure != nil {
			reply = lookupTrialReply{elapsed: time.Since(started)}
			c.log.Debug("fallback_relay_evaluation_failed", "entity", entity, "relay", url, "error", failure)
		}
	}()
	page, err := queryRelay(callCtx, "ranking_"+entity, url, filter, 0, boundedPageBytes,
		func(obs readmodel.RelayEventObservation) string {
			if deadline, ok := ctx.Deadline(); ok && obs.ObservedAt.After(deadline) {
				return ""
			}
			match, issue := targets.match(obs)
			if issue != "" {
				return issue
			}
			arrived := obs.ObservedAt.Sub(started)
			if targets.profiles {
				if n := len(reply.versions); n == 0 || match.event.CreatedAt > reply.versions[n-1].created {
					reply.versions = append(reply.versions, observedProfileVersion{match.event.CreatedAt, arrived})
				}
			} else if !reply.hit {
				reply.elapsed = arrived
				cancel()
			}
			reply.hit = true
			return ""
		}, c.publicOnly)
	reply.complete = err == nil && page.complete
	if targets.profiles || !reply.hit {
		reply.elapsed = time.Since(started)
	}
	return reply
}

func addsExactEvent(controls []lookupTrialReply, candidate lookupTrialReply) bool {
	if !candidate.hit {
		return false
	}
	for _, control := range controls {
		if control.hit {
			return false
		}
	}
	return true
}

// Profile serving keeps a short comparison window once the first recent
// version arrives. An audit can observe later frames without giving them
// credit that the foreground lookup could not have used.
func trialProfileWindow(replies []lookupTrialReply, budget time.Duration, freshSince int64) time.Duration {
	for _, reply := range replies {
		for _, version := range reply.versions {
			if version.created >= freshSince {
				budget = min(budget, version.arrived+profileFreshnessWindow)
				break
			}
		}
	}
	return budget
}

func (reply lookupTrialReply) profileVersionBy(window time.Duration) (int64, bool) {
	for i := len(reply.versions) - 1; i >= 0; i-- {
		if version := reply.versions[i]; version.arrived <= window {
			return version.created, true
		}
	}
	return 0, false
}

func compareProfileTrial(controls, trial []lookupTrialReply, budget time.Duration, freshSince int64) (added, older bool) {
	controlWindow := trialProfileWindow(controls, budget, freshSince)
	trialWindow := trialProfileWindow(trial, budget, freshSince)
	controlVersion, hasControl := latestTrialProfile(controls, controlWindow)
	trialVersion, hasTrial := latestTrialProfile(trial, trialWindow)
	return hasTrial && (!hasControl || trialVersion > controlVersion),
		hasControl && (!hasTrial || trialVersion < controlVersion)
}

func latestTrialProfile(replies []lookupTrialReply, window time.Duration) (version int64, found bool) {
	for _, reply := range replies {
		if candidate, ok := reply.profileVersionBy(window); ok && (!found || candidate > version) {
			version, found = candidate, true
		}
	}
	return version, found
}
