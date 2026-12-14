package runtime

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestScopedRefreshRoutesOnlyMatchingSignedWinnerToDurableSlot(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "scoped refresh routing"), "crawl_refresh_routing")
	if err := store.Migrate(ctx, pool, "scoped-refresh-routing"); err != nil {
		t.Fatal(err)
	}
	if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
		t.Fatal(err)
	}
	st, queue := store.NewPostgresStore(pool), jobs.NewQueue(pool)
	fixture := loadContactCrawlEvidence(t)
	prior := nostr.ParseAndValidate(fixture.Synthetic.Prior, nostr.Options{})
	later := nostr.ParseAndValidate(fixture.Synthetic.Later, nostr.Options{})
	if !prior.Valid() || !later.Valid() || prior.Event.Pubkey != later.Event.Pubkey {
		t.Fatal("signed regression fixture has invalid winners")
	}
	const relay = "wss://approved.example"
	processor, err := live.NewProcessor(nil, st, nostr.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := processor.Handle(ctx, relay, fixture.Synthetic.Prior); err != nil {
		t.Fatal(err)
	}
	if err := derivation.NewHandlers(pool).DeriveEventBundle(ctx, prior.Event.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO contact_list_crawl (pubkey, hop) VALUES ($1, 0) ON CONFLICT DO NOTHING", prior.Event.Pubkey); err != nil {
		t.Fatal(err)
	}
	admission := newCrawlRecoveryAdmission(processor, queue)
	cfg := config.IngestorContactCrawlConfig{BatchSize: 1, MaxRelaysPerPubkey: 1, RefetchInterval: time.Hour}
	grant := crawlPermitGrant{
		process: strings.Repeat("a", 32), author: prior.Event.Pubkey,
		candidate: later.Event.ID, predecessor: prior.Event.ID,
		maxWALBytes: 16 << 20, retirementWALBytes: 32 << 20,
	}
	requests := 0
	fetch := fakeCrawlFetcher(func(_ context.Context, route string, filters []backfill.PageRequest, _ backfill.PageLimits) (backfill.PageResult, error) {
		requests++
		if route != relay || len(filters) != 1 || len(filters[0].Authors) != 1 ||
			filters[0].Authors[0] != grant.author || len(filters[0].Kinds) != 1 || filters[0].Kinds[0] != 3 {
			t.Fatalf("unexpected scoped relay request: %s %+v", route, filters)
		}
		return backfill.PageResult{Events: [][]byte{fixture.Synthetic.Later}, EOSESeen: true}, nil
	})
	run := func(scoped crawlPermitGrant) {
		t.Helper()
		finite, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		runContactListCrawlCycle(context.WithValue(finite, crawlPermitGrantKey{}, scoped), nil, st, cfg,
			[]string{relay}, []string{relay}, nil, true, fetch, nil, admission)
	}
	mismatched := grant
	mismatched.predecessor = later.Event.ID
	run(mismatched)
	if requests != 0 {
		t.Fatalf("wrong predecessor dispatched %d relay requests", requests)
	}
	run(grant)
	if requests != 1 {
		t.Fatalf("matching grant dispatched %d relay requests", requests)
	}
	work, err := queue.ClaimAvailableForPool(ctx, "scoped-refresh", jobs.WorkerPoolBackfill, 1)
	if err != nil || len(work) != 1 || work[0].JobType != jobs.JobTypeContactCrawlImport {
		t.Fatalf("unexpected durable slot: %+v %v", work, err)
	}
	var payload jobs.ContactCrawlImportPayload
	if err := json.Unmarshal(work[0].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if !payload.Refresh || payload.RefreshGrant == nil || payload.RefreshGrant.PredecessorEventID != grant.predecessor ||
		payload.Author != grant.author || payload.PermitProcess != grant.process || payload.MaxWALBytes != grant.maxWALBytes ||
		payload.RetirementWALBytes != grant.retirementWALBytes || payload.CheckRefreshGrant(grant.candidate, time.Now()) != nil {
		t.Fatalf("durable admission lost scoped grant: %+v", payload.RefreshGrant)
	}
}
