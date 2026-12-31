package runtime

import (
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

func TestAutonomousSeedRefreshToDurableSlot(t *testing.T) {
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
		response := fixture.Synthetic.Later
		if r.URL.Path == "/old" {
			response = fixture.Synthetic.Prior
		}
		if err := conn.WriteJSON([]any{"EVENT", message[1], response}); err != nil {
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
	cfg := config.IngestorContactCrawlConfig{MaxPending: 100, MaxRelaysPerPubkey: 3, RelayAllowlist: []string{relay}}
	if _, err := pool.Exec(ctx, `INSERT INTO trust_seeds(pubkey,is_active) VALUES($1,true)`, prior.Event.Pubkey); err != nil {
		t.Fatal(err)
	}
	guard := &crawlBackoff{fetcher: backfill.WebsocketFetcher{}, relays: make(map[string]crawlRelayState)}
	process := strings.Repeat("a", 32)
	staleServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = "/old"
		relayServer.Config.Handler.ServeHTTP(w, r)
	}))
	defer staleServer.Close()
	routes := []string{"ws" + strings.TrimPrefix(staleServer.URL, "http"), relay}
	cfg.RelayAllowlist = routes
	held, mutate := true, false
	admission.window = func(now time.Time) (graphPressure, error) {
		if held {
			return graphPressure{}, errContinuousHold
		}
		tier, maintenance := 0, false
		return graphPressure{Lease: continuousLease{ObservedAt: now}, Mutate: mutate, Tier: &tier, Maintenance: &maintenance}, nil
	}
	run := func() string {
		return dispatchContact(ctx, process, active, cfg, routes, routes, nil, false, guard, admission)
	}
	if got := run(); got != "pressure" || requests.Load() != 0 {
		t.Fatalf("unfunded crawl %s", got)
	}
	held = false
	if got := run(); got != "available_deferred" || requests.Load() != 2 {
		t.Fatalf("expected available observation: %s", got)
	}
	var preserved bool
	if err := pool.QueryRow(ctx, `SELECT consecutive_failures=0 AND last_error='available_deferred' AND deferred_id=$2 AND next_eligible_at BETWEEN now()+interval '50s' AND now()+interval '60s' AND lease_token IS NULL AND (SELECT mutation_after IS NULL FROM contact_list_crawl_cursor WHERE id=1) FROM contact_list_crawl WHERE pubkey=$1`, prior.Event.Pubkey, later.Event.ID).Scan(&preserved); err != nil || !preserved {
		t.Fatalf("incorrect failure charge %t %v", preserved, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE contact_list_crawl_cursor SET dispatch_after=NULL; UPDATE contact_list_crawl SET next_eligible_at=now()`); err != nil {
		t.Fatal(err)
	}
	if got := run(); got != "idle" || requests.Load() != 2 {
		t.Fatalf("repeated unfunded request %s", got)
	}
	mutate = true
	if _, err := pool.Exec(ctx, `UPDATE contact_list_crawl_cursor SET mutation_after=now()+interval '1 minute'`); err != nil {
		t.Fatal(err)
	}
	if got := run(); got != "idle" || requests.Load() != 2 {
		t.Fatalf("durable cooldown bypass %s", got)
	}
	if _, err := pool.Exec(ctx, `UPDATE contact_list_crawl_cursor SET mutation_after=NULL`); err != nil {
		t.Fatal(err)
	}
	// The second turn rotates onto just the stale route. Reopening the
	// lifecycle must not lose the deferred ordering boundary.
	active, err = st.OpenLiveLifecycle(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := run(); got != "older_candidate" || requests.Load() != 3 {
		t.Fatalf("stale confirmation %s requests %d", got, requests.Load())
	}
	if _, err := pool.Exec(ctx, `UPDATE contact_list_crawl_cursor SET dispatch_after=NULL; UPDATE contact_list_crawl SET next_eligible_at=now()`); err != nil {
		t.Fatal(err)
	}
	if got := run(); got != "queued" || requests.Load() != 5 {
		t.Fatalf("dispatch %s requests %d", got, requests.Load())
	}
	if got := run(); got != "admission_busy" || requests.Load() != 5 {
		t.Fatalf("duplicate dispatch %s", got)
	}
	work, err := queue.ClaimAvailableForPool(ctx, "scoped-refresh", jobs.WorkerPoolBackfill, 1)
	if err != nil || len(work) != 1 || work[0].JobType != jobs.JobTypeContactCrawlImport {
		t.Fatalf("unexpected durable slot: %+v %v", work, err)
	}
	var payload jobs.ContactCrawlImportPayload
	if err := json.Unmarshal(work[0].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if !payload.Refresh || payload.RefreshGrant == nil || payload.RefreshGrant.PredecessorEventID != prior.Event.ID ||
		payload.LifecycleGeneration != policy.Generation || payload.LifecycleDigest != policy.Digest ||
		payload.Author != prior.Event.Pubkey || payload.PermitProcess != process || payload.MaxWALBytes != 512<<20 ||
		payload.RetirementWALBytes != 32<<20 || payload.CheckRefreshGrant(later.Event.ID, time.Now()) != nil {
		t.Fatalf("durable admission lost scoped grant: %+v", payload.RefreshGrant)
	}
}

func TestGraphWindowRequiresTwoFreshMatchingObservations(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	ok, maintenance, tier := true, false, 2
	g := continuousAdmission{available: func() (uint64, error) { return continuousMinimumFree, nil }}
	g.config.ContinuousAdmission = dir + "/live"
	g.config.DatasetEpoch, g.config.AdmissionMountID, g.config.AdmissionPGSystemID = "fresh", "8:1", "42"
	lease := continuousLease{Epoch: "fresh", MountID: "8:1", PGSystemID: "42", ObservedAt: now, Allow: &ok}
	writeContinuousLease(t, dir+"/live", lease)
	ref := store.LifecycleProposalRef{Generation: 1, Digest: strings.Repeat("a", 64)}
	p := graphPressure{Lease: lease, Generation: 1, Digest: ref.Digest, Tier: &tier, Maintenance: &maintenance, Mutate: true}
	check := func(want bool) {
		t.Helper()
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dir+"/graph.json", raw, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := g.graphWindow(dir+"/graph.json", ref, now); (err == nil) != want {
			t.Fatalf("window=%v expected=%t", err, want)
		}
	}
	check(true)
	p.ObservedAt = now.Add(-15 * time.Second)
	check(false)
	p.ObservedAt = now
	p.Generation++
	check(false)
	p.Generation--
	p.Maintenance = nil
	check(false)
	p.Maintenance = &maintenance
	lease.ObservedAt = now.Add(-time.Minute)
	writeContinuousLease(t, dir+"/live", lease)
	check(false)
}
