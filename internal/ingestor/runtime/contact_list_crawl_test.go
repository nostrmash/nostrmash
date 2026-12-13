package runtime

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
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

type fakeContactCrawlStore struct {
	claimed       []store.ContactListCrawlEntry
	state         string
	found         *bool
	failed        error
	shadowReads   int
	orderedClaims int
	plainClaims   int
	importClaims  int
}

func (f *fakeContactCrawlStore) SeedContactListCrawl(context.Context, int, time.Duration, int) (int, error) {
	return 0, nil
}

func (f *fakeContactCrawlStore) ClaimContactListFirstImport(context.Context, string, time.Duration) ([]store.ContactListCrawlEntry, error) {
	f.importClaims++
	return f.claimed, nil
}

func (f *fakeContactCrawlStore) CompareContactCrawlDiscovery(context.Context, int) (store.ContactCrawlPriorityShadow, error) {
	f.shadowReads++
	return store.ContactCrawlPriorityShadow{}, nil
}

func (f *fakeContactCrawlStore) ClaimContactListCrawlWithReputation(context.Context, int, time.Duration) ([]store.ContactListCrawlEntry, store.ContactCrawlPriorityShadow, error) {
	f.orderedClaims++
	return f.claimed, store.ContactCrawlPriorityShadow{}, nil
}

func (f *fakeContactCrawlStore) ClaimContactListCrawl(context.Context, int, time.Duration) ([]store.ContactListCrawlEntry, error) {
	f.plainClaims++
	return f.claimed, nil
}

func (f *fakeContactCrawlStore) MarkContactListCrawlFetched(_ context.Context, _ store.ContactListCrawlEntry, winner string, _ int, _ time.Duration) error {
	foundList := winner != ""
	f.found = &foundList
	return nil
}

func (f *fakeContactCrawlStore) MarkContactListCrawlFailed(_ context.Context, _ store.ContactListCrawlEntry, _ time.Duration, cause error) error {
	f.failed = cause
	return nil
}

func (f *fakeContactCrawlStore) AdvanceContactListExpansion(context.Context, int, int) (int, error) {
	return 0, nil
}

func (f *fakeContactCrawlStore) ContactListCrawlDueByHop(context.Context) (map[int]int, error) {
	return map[int]int{0: 1}, nil
}

func (f *fakeContactCrawlStore) LatestKind10002Raw(context.Context, string) ([]byte, error) {
	return nil, nil
}

func (f *fakeContactCrawlStore) CheckContactListCrawl(context.Context, string, string) (string, error) {
	return f.state, nil
}

func TestContactListCrawlReputationOptIn(t *testing.T) {
	for _, tc := range []struct {
		name        string
		shadow      bool
		ordering    bool
		firstImport bool
		wantShadow  int
		wantPlain   int
		wantOrdered int
		wantImports int
	}{
		{name: "default", wantPlain: 1},
		{name: "shadow", shadow: true, wantShadow: 1, wantPlain: 1},
		{name: "ordering", ordering: true, wantOrdered: 1},
		{name: "ordering subsumes shadow", ordering: true, shadow: true, wantOrdered: 1},
		{name: "first import ignores reputation and shadow", ordering: true, shadow: true, firstImport: true, wantImports: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &fakeContactCrawlStore{}
			var firstImport *crawlRecoveryAdmission
			if tc.firstImport {
				firstImport = &crawlRecoveryAdmission{}
			}
			ctx := context.WithValue(t.Context(), crawlPermitGrantKey{}, crawlPermitGrant{author: strings.Repeat("a", 64)})
			runContactListCrawlCycle(ctx, nil, st, config.IngestorContactCrawlConfig{
				BatchSize: 6, ReputationShadow: tc.shadow, ReputationOrdering: tc.ordering,
			}, nil, nil, nil, true, nil, nil, firstImport)
			if st.shadowReads != tc.wantShadow || st.plainClaims != tc.wantPlain || st.orderedClaims != tc.wantOrdered || st.importClaims != tc.wantImports {
				t.Fatalf("shadow/plain/ordered/import calls = %d/%d/%d/%d; want %d/%d/%d/%d",
					st.shadowReads, st.plainClaims, st.orderedClaims, st.importClaims, tc.wantShadow, tc.wantPlain, tc.wantOrdered, tc.wantImports)
			}
		})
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

func TestCrawlReconciliationRetriesPartialRejectedAndSuperseded(t *testing.T) {
	fixture := loadContactCrawlEvidence(t)
	signed := nostr.ParseAndValidate(fixture.Synthetic.Later, nostr.Options{}).Event
	const first, second = "wss://one.example", "wss://two.example"
	routes := map[string][]string{signed.Pubkey: {first, second}}
	bad := bytes.Replace(fixture.Synthetic.Later, []byte(signed.Sig), []byte(strings.Repeat("0", 128)), 1)
	for _, tc := range []struct {
		name     string
		second   [][]byte
		relayErr error
		local    string
		want     string
	}{
		{name: "relay failure preserves the better signed hint", relayErr: context.DeadlineExceeded, want: "partial"},
		{name: "invalid signature never certifies EOSE", second: [][]byte{bad}, want: "rejected_page"},
		{name: "local newer winner", local: "superseded", want: "superseded"},
		{name: "locally rejected", local: "not_accepted", want: "not_accepted"},
		{name: "projector has not caught up", local: "projection_pending", want: "projection_pending"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fetcher := fakeCrawlFetcher(func(_ context.Context, relay string, _ []backfill.PageRequest, _ backfill.PageLimits) (backfill.PageResult, error) {
				if relay == first {
					return backfill.PageResult{Events: [][]byte{fixture.Synthetic.Later}, EOSESeen: true}, nil
				}
				return backfill.PageResult{Events: tc.second, EOSESeen: tc.relayErr == nil}, tc.relayErr
			})
			results := fetchCrawlAuthors(t.Context(), fetcher, routes, 3)
			ingested := false
			disposition, err := reconcileCrawlAuthor(t.Context(), &fakeContactCrawlStore{state: tc.local}, func(_ context.Context, relay string, payload []byte) error {
				ingested = relay == first && bytes.Equal(payload, fixture.Synthetic.Later)
				return nil
			}, signed.Pubkey, results[signed.Pubkey])
			if disposition != tc.want || err == nil || !ingested {
				t.Fatalf("disposition=%q error=%v ingested=%t", disposition, err, ingested)
			}
		})
	}
}

func TestRunContactListCrawlCycleRecordsProjectedWinnerOnly(t *testing.T) {
	fixture := loadContactCrawlEvidence(t)
	signed := nostr.ParseAndValidate(fixture.Synthetic.Prior, nostr.Options{}).Event
	for _, tc := range []struct {
		name, state string
		hop         int
	}{
		{"current", "current", 0},
		{"at hop limit", "current", 2},
		{"pending", "projection_pending", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &fakeContactCrawlStore{claimed: []store.ContactListCrawlEntry{{Pubkey: signed.Pubkey, Hop: tc.hop}}, state: tc.state}
			runContactListCrawlCycle(t.Context(), nil, st, config.IngestorContactCrawlConfig{
				BatchSize: 1, MaxHops: 2, MaxPending: 100, MaxRelaysPerPubkey: 1, RefetchInterval: time.Hour,
			}, []string{"wss://one.example"}, []string{"wss://one.example"}, nil, true,
				fakeCrawlFetcher(func(_ context.Context, _ string, filters []backfill.PageRequest, _ backfill.PageLimits) (backfill.PageResult, error) {
					if filters[0].Kinds[0] == 3 {
						return backfill.PageResult{Events: [][]byte{fixture.Synthetic.Prior}, EOSESeen: true}, nil
					}
					return backfill.PageResult{EOSESeen: true}, nil
				}), func(context.Context, string, []byte) error { return nil }, nil)
			if tc.state == "current" && (st.found == nil || !*st.found || st.failed != nil) || tc.state != "current" && st.failed == nil {
				t.Fatalf("found=%v failed=%v", st.found, st.failed)
			}
		})
	}
}

func TestCrawlFirstImportOnlyStagesCompleteKind3(t *testing.T) {
	fixture := loadContactCrawlEvidence(t)
	signed := nostr.ParseAndValidate(fixture.Synthetic.Prior, nostr.Options{})
	if !signed.Valid() {
		t.Fatal(signed.Err)
	}
	for _, complete := range []bool{false, true} {
		st := &fakeContactCrawlStore{
			claimed: []store.ContactListCrawlEntry{{Pubkey: signed.Event.Pubkey, Token: "lease"}},
			state:   "projection_pending",
		}
		called := 0
		fetch := fakeCrawlFetcher(func(_ context.Context, _ string, filters []backfill.PageRequest, _ backfill.PageLimits) (backfill.PageResult, error) {
			if len(filters) != 1 || filters[0].Kinds[0] != 3 {
				t.Errorf("first-import request used metadata or other filters: %+v", filters)
			}
			return backfill.PageResult{Events: [][]byte{fixture.Synthetic.Prior}, EOSESeen: complete}, nil
		})
		ctx := context.WithValue(t.Context(), crawlPermitGrantKey{}, crawlPermitGrant{author: signed.Event.Pubkey})
		runContactListCrawlCycle(ctx, nil, st, config.IngestorContactCrawlConfig{
			BatchSize: 1, MaxRelaysPerPubkey: 1, RefetchInterval: time.Hour,
		}, []string{"wss://approved.example"}, []string{"wss://approved.example"}, nil, true, fetch, nil, &crawlRecoveryAdmission{
			handle: func(_ context.Context, entry store.ContactListCrawlEntry, candidate crawlCandidate, cooldown time.Duration) error {
				called++
				if entry.Token != "lease" || candidate.event.ID != signed.Event.ID || cooldown != time.Hour {
					t.Fatalf("queued candidate = %+v from %+v with cooldown %v", candidate.event, entry, cooldown)
				}
				return nil
			},
		})
		if complete && (called != 1 || st.found != nil || st.failed != nil) || !complete && (called != 0 || st.failed == nil) {
			t.Fatalf("complete=%v staged=%d marked=%v failure=%v", complete, called, st.found, st.failed)
		}
	}
}
