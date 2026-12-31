package relaylookup

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/gorilla/websocket"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func sampleRelay(now time.Time, count, gains, failures int, spent float64) []relayRankingSample {
	out := make([]relayRankingSample, count)
	for i := range out {
		out[i] = relayRankingSample{observed: now, added: i < gains, unresolved: i >= count-failures, spent: spent}
	}
	return out
}

func TestRelayPromotionRequiresEnoughRecentEvidenceAndGuardrails(t *testing.T) {
	now := time.Now()
	baseline := sampleRelay(now, 20, 2, 0, .35)
	staleChallenger := sampleRelay(now, 20, 8, 0, .35)
	staleChallenger[19].older = true
	for _, test := range []struct {
		name       string
		challenger []relayRankingSample
		want       string
	}{
		{name: "useful", challenger: sampleRelay(now, 20, 8, 0, .4), want: "challenger"},
		{name: "small_gain", challenger: sampleRelay(now, 20, 3, 0, .35), want: "incumbent"},
		{name: "small_sample", challenger: sampleRelay(now, 19, 16, 0, .3), want: "incumbent"},
		{name: "old_sample", challenger: sampleRelay(now.Add(-3*time.Hour), 20, 15, 0, .3), want: "incumbent"},
		{name: "older_profile", challenger: staleChallenger, want: "incumbent"},
		{name: "too_slow", challenger: sampleRelay(now, 20, 18, 0, .55), want: "incumbent"},
		{name: "too_many_unresolved", challenger: sampleRelay(now, 20, 8, 3, .3), want: "incumbent"},
	} {
		t.Run(test.name, func(t *testing.T) {
			group := &relayRankingGroup{samples: map[string][]relayRankingSample{
				"incumbent":  baseline,
				"challenger": test.challenger,
			}}
			if got := group.choose([]string{"incumbent", "challenger"}, now); got != test.want {
				t.Fatalf("pool chose %s, want %s", got, test.want)
			}
		})
	}
}

func TestRankingIsScopedToEntityAndLeadingRelays(t *testing.T) {
	client := NewSplitClient(Config{Bounded: true, MaxFanout: 3})
	client.EnableLookupRanking(t.Context())
	pool := client.SetRegistryRelays([]string{
		"wss://first.example", "wss://second.example", "wss://incumbent.example", "wss://challenger.example",
	}, []string{"wss://floor.example"}, 8)
	anchors, candidates := client.rankingPool(pool, 3)
	if !slices.Equal(candidates, pool[2:4]) {
		t.Fatalf("expected registry candidates only, got %v", candidates)
	}
	now := time.Now()
	group := client.ranking.group("profile", anchors, candidates)
	group.samples[candidates[0]] = sampleRelay(now, 30, 2, 0, .3)
	group.samples[candidates[1]] = sampleRelay(now, 30, 10, 0, .3)
	if got := client.rankLookupRelays("profile", pool, 3); !slices.Equal(got[:3], []string{pool[0], pool[1], pool[3]}) {
		t.Fatalf("profile pool did not promote the challenger: %v", got)
	}
	if got := client.rankLookupRelays("event", pool, 3); !slices.Equal(got, pool) {
		t.Fatalf("profile evidence affected event lookups: %v", got)
	}
	client.registryRefreshedAt = now.Add(-time.Hour)
	if got := client.rankLookupRelays("profile", pool, 3); !slices.Equal(got, pool) {
		t.Fatalf("ranking used an expired registry snapshot: %v", got)
	}
	client.registryRefreshedAt = now

	changed := []string{pool[0], pool[4], pool[2], pool[3]}
	if got := client.rankLookupRelays("profile", changed, 3); !slices.Equal(got, changed) {
		t.Fatalf("evidence transferred to a different control pool: %v", got)
	}
}

func TestProfileContributionRespectsTheServingWindow(t *testing.T) {
	control := []lookupTrialReply{
		{hit: true, versions: []observedProfileVersion{{created: 100, arrived: 100 * time.Millisecond}}},
		{complete: true},
	}
	candidate := lookupTrialReply{hit: true, versions: []observedProfileVersion{
		{created: 90, arrived: 50 * time.Millisecond},
		{created: 120, arrived: 400 * time.Millisecond},
	}}
	if added, older := compareProfileTrial(control, append(slices.Clone(control), candidate), time.Second, 100); added || older {
		t.Fatalf("profile after the serving window changed the score: added = %v, older = %v", added, older)
	}
	candidate.versions[1].arrived = 200 * time.Millisecond
	if added, older := compareProfileTrial(control, append(slices.Clone(control), candidate), time.Second, 100); !added || older {
		t.Fatal("a newer signed profile within the window should earn credit")
	}
	candidate.versions[1] = observedProfileVersion{created: 100, arrived: 55 * time.Millisecond}
	control[0].versions[0] = observedProfileVersion{created: 120, arrived: 290 * time.Millisecond}
	if added, older := compareProfileTrial(control, append(slices.Clone(control), candidate), time.Second, 100); added || !older {
		t.Fatal("an earlier recent version should not get credit for hiding a fresher one")
	}
	if addsExactEvent(control, candidate) || !addsExactEvent(control[1:], candidate) {
		t.Fatal("an exact event only adds value when the controls miss it")
	}
}

func TestExactLookupLearnsFromOptionalTrialWithoutExpandingFanout(t *testing.T) {
	key, err := btcec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	note := buildSignedEvent(t, key, time.Now().Unix(), 1, "available on the challenger")
	id := note["id"].(string)
	empty := func(conn *websocket.Conn, sub string, _ []string) {
		_ = conn.WriteJSON([]any{"EOSE", sub})
	}
	// A signed winner cancels unfinished sockets. Require both controls to
	// have received their REQ before letting this fixture deliver the winner.
	// Separate channels also detect an accidentally repeated destination.
	controls := [2]chan struct{}{make(chan struct{}, 4), make(chan struct{}, 4)}
	control := func(index int) string {
		return profileLookupRelay(t, func(conn *websocket.Conn, sub string, keys []string) {
			controls[index] <- struct{}{}
			empty(conn, sub, keys)
		})
	}
	incumbentCalls := make(chan struct{}, 4)
	incumbent := profileLookupRelay(t, func(conn *websocket.Conn, sub string, keys []string) {
		incumbentCalls <- struct{}{}
		empty(conn, sub, keys)
	})
	challengerRequests := make(chan struct{}, 4)
	allowReply := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(allowReply) })
	defer unblock()
	challenger := profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
		challengerRequests <- struct{}{}
		<-allowReply
		for _, seen := range controls {
			select {
			case <-seen:
			case <-time.After(time.Second):
				t.Error("missing control REQ")
				return
			}
		}
		_ = conn.WriteJSON([]any{"EVENT", sub, note})
		_ = conn.WriteJSON([]any{"EOSE", sub})
	})

	client := NewSplitClient(Config{Timeout: time.Second, Bounded: true, LookupSlots: 3, MaxFanout: 3})
	pool := client.SetRegistryRelays([]string{
		control(0), control(1), incumbent, challenger,
	}, nil, 8)
	client.EnableLookupRanking(t.Context())
	ranking := client.ranking
	ranking.nextTrial = time.Now().Add(time.Hour)
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "http_client")
	before, err := client.FetchObservedEventsByIDs(ctx, []string{id})
	if err != nil || len(before) != 0 || len(incumbentCalls) != 1 {
		t.Fatalf("expected a complete miss through the probe-ranked pool: %v, %v", before, err)
	}

	for _, seen := range controls {
		if len(seen) != 1 {
			t.Fatal("expected one initial request per control")
		}
		<-seen
	}
	ranking.nextTrial = time.Time{}
	anchors, candidates := client.rankingPool(pool, 3)
	group := ranking.group("event", anchors, candidates)
	slices.Sort(candidates)
	group.next = slices.Index(candidates, challenger)
	client.evaluateEligibleLookup("event", id, pool, time.Second)
	guard := time.NewTimer(time.Second)
	defer guard.Stop()
	select {
	case <-challengerRequests:
	case <-guard.C:
		t.Fatal("optional evaluation did not query its challenger")
	}
	if len(client.optionalSlots) != 1 || len(client.lookupSlots) != 1 {
		t.Fatal("the evaluation must use one optional lookup slot")
	}
	first, err := client.reserveLookup(ctx, "event")
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.reserveLookup(ctx, "event")
	if err != nil {
		first()
		t.Fatal(err)
	}
	second()
	first()
	unblock()

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		ranking.mu.Lock()
		samples := group.samples[challenger]
		if len(samples) > 0 {
			if !samples[0].added || samples[0].unresolved {
				ranking.mu.Unlock()
				t.Fatalf("challenger did not earn credit for the unique event: %+v", samples[0])
			}
			// Simulate prior comparable, completed evaluations so the next
			// foreground request can exercise the promotion.
			now := time.Now()
			group.samples[incumbent] = sampleRelay(now, 20, 1, 0, .4)
			group.samples[challenger] = sampleRelay(now, 20, 7, 0, .4)
			ranking.mu.Unlock()
			break
		}
		ranking.mu.Unlock()
		select {
		case <-ticker.C:
		case <-guard.C:
			t.Fatal("optional evaluation did not publish its sample")
		}
	}

	after, err := client.FetchObservedEventsByIDs(ctx, []string{id})
	if err != nil || len(after[id].RelayObservations) != 1 || after[id].RelayObservations[0].RelayURL != challenger {
		t.Fatalf("learned ranking did not serve the signed note: %v, %v", after, err)
	}
	if len(incumbentCalls) != 1 || len(controls[0]) != 0 || len(controls[1]) != 0 || len(challengerRequests) != 1 {
		t.Fatal("promoting the challenger expanded the foreground fan-out")
	}
}

func TestConfiguredRankingCanOnlyPromoteAnApprovedHealthyChallenger(t *testing.T) {
	const incumbent = "wss://incumbent.example"
	const challenger = "wss://challenger.example"
	const unhealthy = "wss://unhealthy.example"
	pool := []string{"wss://first.example", "wss://second.example", incumbent, challenger, unhealthy}
	client := NewSplitClient(Config{EventURLs: pool, Bounded: true, MaxFanout: 3})
	client.EnableLookupRanking(t.Context())
	client.SetConfiguredRankingEligibility(map[string]struct{}{
		challenger: {}, "wss://not-configured.example": {},
	})
	anchors, candidates := client.rankingPool(client.EventRelays(), 3)
	if !slices.Equal(candidates, []string{incumbent, challenger}) {
		t.Fatalf("configured ranking candidates %v", candidates)
	}
	g := client.ranking.group("event", anchors, candidates)
	now := time.Now()
	g.samples[incumbent] = sampleRelay(now, 20, 1, 0, .4)
	g.samples[challenger] = sampleRelay(now, 20, 7, 0, .4)
	if got := client.rankLookupRelays("event", client.EventRelays(), 3); got[2] != challenger {
		t.Fatalf("the healthy configured backup did not earn the third position: %v", got)
	}
	client.SetConfiguredRankingEligibility(nil)
	if got := client.rankLookupRelays("event", client.EventRelays(), 3); !slices.Equal(got, pool) {
		t.Fatalf("ranking continued to promote after losing health eligibility: %v", got)
	}
}

func TestRankingEvidenceCountsDistinctRecentCohorts(t *testing.T) {
	now := time.Now()
	samples := []relayRankingSample{
		{observed: now.Add(-3 * time.Hour), cohort: 1},
		{observed: now.Add(-time.Hour), cohort: 2},
		{observed: now.Add(-time.Minute), cohort: 2},
		{observed: now, cohort: 3},
	}
	count, distinct := countRankingEvidence(samples, now.Add(-rankingSampleLifetime))
	if count != 3 || distinct != 2 {
		t.Fatalf("ranking evidence count=%d, distinct=%d", count, distinct)
	}
}

func TestFixedReferenceKeepsThreeSlotsAndDoesNotTrialSpareRelays(t *testing.T) {
	var requested atomic.Int32
	var spareRequested atomic.Int32
	makeRelay := func(count *atomic.Int32) string {
		return profileLookupRelay(t, func(conn *websocket.Conn, sub string, _ []string) {
			count.Add(1)
			_ = conn.WriteJSON([]any{"EOSE", sub})
		})
	}
	relays := []string{makeRelay(&requested), makeRelay(&requested), makeRelay(&requested), makeRelay(&spareRequested)}
	client := NewSplitClient(Config{EventURLs: relays, Bounded: true, Timeout: time.Second, LookupSlots: 3, MaxFanout: 3})
	if slots, optional := client.LookupCapacity(); slots != 3 || optional != 1 {
		t.Fatalf("fixed lookup capacity = %d/%d", slots, optional)
	}
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackEventByID, "http_client")
	for _, id := range []string{strings.Repeat("a", 64), strings.Repeat("b", 64)} {
		found, err := client.FetchObservedEventsByIDs(ctx, []string{id})
		if len(found) != 0 || err != nil {
			t.Fatalf("expected completed fixed-prefix miss: %v, %v", found, err)
		}
	}
	if requested.Load() != 6 || spareRequested.Load() != 0 {
		t.Fatalf("fixed arm contacts = %d prefix / %d spare", requested.Load(), spareRequested.Load())
	}
}
