package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

func TestWriteRelaysFromKind10002(t *testing.T) {
	t.Parallel()
	raw := []byte(`{"kind":10002,"tags":[["r","wss://write.example"],["r","wss://both.example","write"],["r","wss://read.example","read"],["r","wss://other.example","unknown"],["p","ignored"]]}`)
	got := writeRelaysFromKind10002(raw)
	want := []string{"wss://write.example", "wss://both.example"}
	if len(got) != len(want) {
		t.Fatalf("relays = %#v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("relays = %#v, want %#v", got, want)
		}
	}
	if writeRelaysFromKind10002([]byte(`{"kind":3,"tags":[["r","wss://nope.example"]]}`)) != nil {
		t.Fatal("kind 3 was treated as a relay list")
	}
	if writeRelaysFromKind10002([]byte(`{`)) != nil {
		t.Fatal("invalid json returned relays")
	}
}

func TestSelectContactCrawlRelays(t *testing.T) {
	t.Parallel()
	allow := []string{"wss://write.example", "wss://second.example", "wss://third.example", "wss://fourth.example"}
	got := selectContactCrawlRelays(
		[]string{"wss://WRITE.example/", "wss://read-not-allow.example", "wss://second.example", "wss://third.example", "wss://fourth.example"},
		[]string{"wss://fallback.example"},
		allow,
		[]string{"wss://second.example"},
		true,
		3,
	)
	want := []string{"wss://write.example", "wss://third.example", "wss://fourth.example"}
	if len(got) != len(want) {
		t.Fatalf("relays = %#v, want %#v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("relays = %#v, want %#v", got, want)
		}
	}

	fallback := selectContactCrawlRelays(
		[]string{"wss://outside.example", "ws://insecure.example"},
		[]string{"wss://fallback.example", "wss://disabled.example", "wss://outside.example", "ws://skip.example"},
		[]string{"wss://fallback.example"},
		[]string{"wss://disabled.example"},
		true,
		3,
	)
	if len(fallback) != 1 || fallback[0] != "wss://fallback.example" {
		t.Fatalf("fallback = %#v", fallback)
	}
}

type fakeCrawlFetcher func(context.Context, string, []backfill.PageRequest, backfill.PageLimits) (backfill.PageResult, error)

func (f fakeCrawlFetcher) FetchBoundedPage(ctx context.Context, relay string, requests []backfill.PageRequest, limits backfill.PageLimits) (backfill.PageResult, error) {
	return f(ctx, relay, requests, limits)
}

func TestCrawlReconcilesSignedListsAcrossRelays(t *testing.T) {
	fixture := loadContactCrawlEvidence(t)
	prior := nostr.ParseAndValidate(fixture.Synthetic.Prior, nostr.Options{}).Event
	tie := nostr.ParseAndValidate(fixture.Synthetic.Tie, nostr.Options{}).Event
	empty := nostr.ParseAndValidate(fixture.PublicEmpty.Event, nostr.Options{}).Event
	routes := map[string][]string{
		prior.Pubkey: {"wss://one.example", "wss://two.example"},
		empty.Pubkey: {"wss://one.example"},
	}
	fetcher := fakeCrawlFetcher(func(_ context.Context, relay string, requests []backfill.PageRequest, limits backfill.PageLimits) (backfill.PageResult, error) {
		for _, filter := range requests {
			if len(filter.Authors) != 1 || filter.Limit != 1 || len(filter.Kinds) != 1 || filter.Kinds[0] != 3 || filter.Since != nil {
				t.Errorf("unexpected bounded filter: %#v", filter)
			}
		}
		if limits.Timeout <= 0 || limits.TotalBytes <= 0 || limits.FrameBytes <= 0 || limits.Frames <= 0 {
			t.Errorf("unbounded request: %+v", limits)
		}
		if relay == "wss://one.example" {
			if len(requests) != 2 {
				t.Errorf("shared relay had %d filters", len(requests))
			}
			return backfill.PageResult{Events: [][]byte{fixture.Synthetic.Prior, fixture.PublicEmpty.Event}, EOSESeen: true}, nil
		}
		return backfill.PageResult{Events: [][]byte{fixture.Synthetic.Tie}, EOSESeen: true}, nil
	})
	results := fetchCrawlAuthors(t.Context(), fetcher, routes, 3)
	if winner := results[prior.Pubkey]; !winner.complete || winner.best.event == nil || winner.best.event.ID != min(prior.ID, tie.ID) {
		t.Fatalf("same-time winner: %+v", winner)
	}
	if winner := results[empty.Pubkey]; !winner.complete || winner.best.event == nil || winner.best.event.ID != empty.ID || len(winner.best.event.Tags) != 0 {
		t.Fatalf("valid empty winner: %+v", winner)
	}
}

func TestPartialOrRejectedPageDoesNotCertifyCandidate(t *testing.T) {
	f := loadContactCrawlEvidence(t)
	event := nostr.ParseAndValidate(f.Synthetic.Later, nostr.Options{}).Event
	for _, bad := range []backfill.PageResult{{Events: [][]byte{f.Synthetic.Later}}, {EOSESeen: true, Events: [][]byte{[]byte("{}")}}, {EOSESeen: true, Events: [][]byte{f.Synthetic.Later, f.Synthetic.Prior}}} {
		fetch := fakeCrawlFetcher(func(_ context.Context, relay string, _ []backfill.PageRequest, _ backfill.PageLimits) (backfill.PageResult, error) {
			if relay == "bad" {
				return bad, nil
			}
			return backfill.PageResult{EOSESeen: true, Events: [][]byte{f.Synthetic.Later}}, nil
		})
		got := fetchCrawlAuthors(t.Context(), fetch, map[string][]string{event.Pubkey: {"bad", "ok"}}, 3)[event.Pubkey]
		if got.complete || got.best.event == nil || got.best.event.ID != event.ID {
			t.Fatal("partial observation lost or certified")
		}
	}
}

func TestCrawlRetriesCanExcludeFailedRoutes(t *testing.T) {
	preferred := []string{"wss://a.example", "wss://b.example", "wss://c.example"}
	fallback := []string{"wss://d.example"}
	approved := append(preferred, fallback...)
	seen := map[string]bool{}
	for attempt := 1; attempt <= 8; attempt++ {
		limit := 3
		if attempt%2 == 0 {
			limit = 1
		}
		routes := crawlRoutes(preferred, fallback, approved, true, limit, attempt, true)
		if len(routes) == 1 {
			seen[routes[0]] = true
		} else if len(routes) != 3 || routes[2] != fallback[0] {
			t.Fatalf("missing fallback: %v", routes)
		}
	}
	if len(seen) != 4 {
		t.Fatalf("route starvation %v", seen)
	}
}

func TestContactRefreshEconomics(t *testing.T) {
	const cohort = 20 + 3282 + 40176
	day := float64(24 * time.Hour)
	// At the measured mature cohort, stable refreshes including the
	// critical two-route average must leave at least half the request ceiling.
	need := func(tier, count int) float64 {
		changed := contactRefreshDelay(tier, cohort, false)
		stable := contactRefreshDelay(tier, cohort, true)
		if tier > 0 && changed >= stable {
			t.Fatal("no adaptation")
		}
		return float64(count) * day / float64(stable)
	}
	daily := 2*need(0, 20) + need(1, 3282) + need(2, 40176)
	if daily > 2880 || contactRefreshDelay(0, 100000, true) != 12*time.Hour {
		t.Fatal(daily)
	}
	t.Logf("steady-state route requirement %.1f/day before retries and churn", daily)
}

func TestCappedObservationCannotBecomeAnEmptyList(t *testing.T) {
	for _, page := range []crawlRelayPage{
		{err: backfill.ErrRelayPageCapped},
		{data: backfill.PageResult{EOSESeen: true, Events: [][]byte{make([]byte, nostr.ContactListWireBytes+1)}}},
	} {
		page.authors = []string{"author"}
		results := map[string]crawlAuthorResult{"author": {complete: true}}
		mergeCrawlRelayPage(results, page, 3)
		if got := results["author"]; got.complete || !got.capped || got.best.event != nil {
			t.Fatal(got)
		}
	}
}

func TestContactCrawlPressureRecheckKeepsDispatchInterval(t *testing.T) {
	const interval = time.Minute
	if got := contactCrawlNextDelay(interval, "pressure"); got != 5*time.Second {
		t.Fatalf("read-only pressure recheck = %s", got)
	}
	for _, outcome := range []string{"idle", "queued", "no_candidate", "confirmed", "admission_busy", "available_deferred"} {
		if got := contactCrawlNextDelay(interval, outcome); got != interval {
			t.Fatalf("%s changed the dispatch interval to %s", outcome, got)
		}
	}
}
