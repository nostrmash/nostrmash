package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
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
	var requests atomic.Int32
	upgrader := websocket.Upgrader{}
	relayServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		var message []json.RawMessage
		if err := conn.ReadJSON(&message); err != nil || len(message) != 3 || string(message[0]) != `"REQ"` {
			t.Errorf("unexpected refresh subscription: %s %v", message, err)
			return
		}
		var filter struct {
			Authors []string `json:"authors"`
			Kinds   []int    `json:"kinds"`
			Limit   int      `json:"limit"`
		}
		if err := json.Unmarshal(message[2], &filter); err != nil || len(filter.Authors) != 1 || filter.Authors[0] != prior.Event.Pubkey ||
			len(filter.Kinds) != 1 || filter.Kinds[0] != 3 || filter.Limit != 1 {
			t.Errorf("unexpected refresh filter: %+v %v", filter, err)
			return
		}
		requests.Add(1)
		if err := conn.WriteJSON([]any{"EVENT", message[1], fixture.Synthetic.Later}); err != nil {
			t.Error(err)
			return
		}
		if err := conn.WriteJSON([]any{"EOSE", message[1]}); err != nil {
			t.Error(err)
		}
	}))
	defer relayServer.Close()
	relay := "ws" + strings.TrimPrefix(relayServer.URL, "http")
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
	manifest, err := os.ReadFile("../../../docs/design/lifecycle/balanced-minimum-review.json")
	if err != nil {
		t.Fatal(err)
	}
	policy, err := config.ResolveLifecyclePolicy(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ProposeLifecyclePolicy(ctx, pool, policy, store.LifecycleProposalRef{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE lifecycle_policy_state DROP CONSTRAINT lifecycle_active_legacy_only"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_state SET active_generation=$1,active_digest=$2 WHERE singleton`, policy.Generation, policy.Digest); err != nil {
		t.Fatal(err)
	}
	active, err := st.OpenLiveLifecycle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ClaimContactListRefresh(ctx, prior.Event.Pubkey, prior.Event.ID, time.Minute); !errors.Is(err, store.ErrLifecycleGeneration) {
		t.Fatalf("stale Legacy worker could claim a refresh: %v", err)
	}
	authority := store.LifecycleProposalRef{Generation: policy.Generation, Digest: policy.Digest}
	admission := newCrawlRecoveryAdmission(processor, queue, authority)
	cfg := config.IngestorContactCrawlConfig{BatchSize: 1, MaxPending: 100, MaxRelaysPerPubkey: 1, RefetchInterval: time.Hour}
	grant := crawlPermitGrant{
		process: strings.Repeat("a", 32), author: prior.Event.Pubkey,
		candidate: later.Event.ID, predecessor: prior.Event.ID,
		maxWALBytes: 16 << 20, retirementWALBytes: 32 << 20,
	}
	var debits atomic.Int32
	grant.charge = func() error { debits.Add(1); return nil }
	fetch := &crawlBackoff{fetcher: backfill.WebsocketFetcher{}, perRelayCap: 1, relays: make(map[string]crawlRelayState)}
	run := func(scoped crawlPermitGrant) {
		t.Helper()
		finite, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		runContactListCrawlCycle(context.WithValue(finite, crawlPermitGrantKey{}, scoped), nil, active, cfg,
			[]string{relay}, []string{relay}, nil, false, fetch, nil, admission)
	}
	mismatched := grant
	mismatched.predecessor = later.Event.ID
	run(mismatched)
	if requests.Load() != 0 || debits.Load() != 0 {
		t.Fatalf("wrong predecessor dispatched %d relay requests and %d debits", requests.Load(), debits.Load())
	}
	var frontierExists bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS (SELECT FROM contact_list_crawl WHERE pubkey=$1)", prior.Event.Pubkey).
		Scan(&frontierExists); err != nil || frontierExists {
		t.Fatalf("wrong predecessor enrolled a frontier row: %t %v", frontierExists, err)
	}
	// Interrupt before enqueue, then restart. A failed refresh must release
	// its own lease, retain the previous graph and respect the retry floor.
	for i := 0; i < 2; i++ {
		claims, err := active.ClaimOrEnrollContactListRefresh(ctx, grant.author, grant.predecessor, time.Minute, 100)
		if err != nil || len(claims) != 1 {
			t.Fatalf("claim refresh: %v %v", claims, err)
		}
		if i == 0 {
			err = active.ReleaseUnqueuedContactListFirstImport(ctx, claims[0])
		} else {
			err = active.MarkContactListCrawlFailed(ctx, claims[0], time.Minute, errors.New("partial"))
		}
		if err != nil {
			t.Fatal(err)
		}
		var settled bool
		if err = pool.QueryRow(ctx, `SELECT lease_token IS NULL AND lease_until IS NULL AND found_list AND next_eligible_at>now() FROM contact_list_crawl WHERE pubkey=$1`, grant.author).Scan(&settled); err != nil || !settled {
			t.Fatalf("refresh not deferred: %v", err)
		}
		if _, err = pool.Exec(ctx, `UPDATE contact_list_crawl SET next_eligible_at=now() WHERE pubkey=$1`, grant.author); err != nil {
			t.Fatal(err)
		}
	}
	run(grant)
	if requests.Load() != 1 || debits.Load() != 1 {
		t.Fatalf("matching grant dispatched %d relay requests and %d debits", requests.Load(), debits.Load())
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
		payload.LifecycleGeneration != policy.Generation || payload.LifecycleDigest != policy.Digest ||
		payload.Author != grant.author || payload.PermitProcess != grant.process || payload.MaxWALBytes != grant.maxWALBytes ||
		payload.RetirementWALBytes != grant.retirementWALBytes || payload.CheckRefreshGrant(grant.candidate, time.Now()) != nil {
		t.Fatalf("durable admission lost scoped grant: %+v", payload.RefreshGrant)
	}
}
