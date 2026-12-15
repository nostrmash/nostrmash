package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/btcsuite/btcd/btcec/v2/schnorr"
	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/meili"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/redis/go-redis/v9"
)

// The dedicated CI invocation uses its own disposable services and synthetic
// data. The bootstrap filesystem limit is tested separately, with the physical
// reserve kept in the shipped code.
func TestDisposableBootstrapRehearsal(t *testing.T) {
	if os.Getenv("RUN_DISPOSABLE_BOOTSTRAP_REHEARSAL") != "1" {
		t.Skip("run in the dedicated disposable rehearsal job")
	}
	dbURL := dbtest.DatabaseURL(t, "bounded bootstrap")
	meiliURL := dbtest.MeiliURL(t, "bounded bootstrap")
	ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
	defer cancel()
	start := time.Now()
	sharedRelease := os.Getenv("RUN_COLOCATED_CUTOVER") == "1"
	var pool *pgxpool.Pool
	if sharedRelease {
		if os.Getenv("GITHUB_ACTIONS") != "true" || dbURL != "postgres://nostrmash:nostrmash@localhost:5432/postgres?sslmode=disable" {
			t.Fatal("the coordinated rehearsal requires the ephemeral hosted database")
		}
		var err error
		pool, err = pgxpool.New(ctx, dbURL)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
	} else {
		pool = dbtest.SetupSchemaPool(t, ctx, dbURL, "bounded_bootstrap")
	}
	var baseline string
	if err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&baseline); err != nil {
		t.Fatal(err)
	}
	token := fmt.Sprintf("nmrehearsal%d", start.UnixNano())
	if sharedRelease {
		// Native search may short-circuit an opaque alphanumeric token as
		// an obvious miss. Use ordinary indexed words for this surface.
		token = "forest recovery rehearsal"
	}
	pubkey, id, note := rehearsalSignedNote(t, 1, start.Unix(), token)
	_, _, untrusted := rehearsalSignedNote(t, 2, start.Unix(), "untrusted bootstrap fixture")
	if !sharedRelease {
		if err := store.Migrate(ctx, pool, "bounded-bootstrap-rehearsal"); err != nil {
			t.Fatal(err)
		}
		if err := derivation.EnsureRegisteredDerivations(ctx, pool); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "UPDATE qualified_audience_publication SET invalidated=true WHERE singleton AND phase='disabled'"); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "INSERT INTO trust_seeds(pubkey) VALUES ($1)", pubkey); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("clean schema and derivation manifest: %v", time.Since(start))
	server := rehearsalRelay(t, untrusted, note, note)
	defer server.Close()
	relayURL := "ws" + strings.TrimPrefix(server.URL, "http")
	cfg := config.IngestorConfig{
		Runtime: config.IngestorRuntimeConfig{Mode: "live"},
		Relay: config.RelayConfig{ActiveFilterGroup: "default_v1", URLs: []string{relayURL}, Allowlist: []string{relayURL},
			LiveBootstrapLookbackSeconds: 30, LiveResumeOverlapSeconds: 10,
			FilterGroups: map[string]config.FilterGroup{"default_v1": {Kinds: []int{1}}}},
		TrustGate: config.IngestorTrustGateConfig{Mode: "trusted_only"},
	}
	r, err := buildRunner(slog.Default(), cfg, pool)
	if err != nil {
		t.Fatal(err)
	}
	if !sharedRelease {
		if err := r.trustedSet.Refresh(ctx, r.eventStore); err != nil || r.trustedSet.Size() != 0 {
			t.Fatalf("seed alone must not publish membership; size=%d err=%v", r.trustedSet.Size(), err)
		}
		if _, err := pool.Exec(ctx, "INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed) SELECT pubkey,0,true FROM trust_seeds WHERE is_active"); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.trustedSet.Refresh(ctx, r.eventStore); err != nil || r.trustedSet.Size() != 1 || !r.trustedSet.Contains(pubkey) {
		t.Fatalf("trusted seed membership=%d err=%v", r.trustedSet.Size(), err)
	}

	plan := bootstrapPlan{Epoch: token, TicketID: "a0000000000000000000000000000000", PGSystemID: "1",
		Relay: relayURL, Kinds: []int{1}, digest: "synthetic-ticket", StartsAt: start, MaxAttempts: 4,
		MinAccepted: 1, MinAcceptedPercent: 50, MaxWALBytes: 100, DrainWALBytes: 10,
		Observation: filepath.Join(t.TempDir(), "sample.json")}
	var stopObserver func()
	var restartObserver func() func()
	if sharedRelease {
		restartObserver = configureRehearsalObserver(t, ctx, pool, &plan)
		stopObserver = restartObserver()
		defer func() { stopObserver() }()
	}
	markers := t.TempDir()
	release, err := claimBootstrapPlan(markers, plan.TicketID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if release != nil {
			release()
		}
	}()
	runCtx, halt := context.WithCancelCause(ctx)
	defer halt(nil)
	w := bootstrapWindow{plan: plan, cancel: halt, log: slog.Default(),
		available: func() (uint64, error) { return bootstrapReserve + 1_000_000_000, nil }}
	if !sharedRelease {
		sample := fmt.Sprintf(`{"epoch":%q,"ticket_id":%q,"ticket_sha256":%q,"postgres_system_id":"1","observed_at":%q,"retained_wal_bytes":0,"visible_temp_bytes":0,"wal_bytes_per_second":0,"cumulative_wal_bytes":0,"hold":false}`,
			plan.Epoch, plan.TicketID, plan.digest, time.Now().UTC().Format(time.RFC3339Nano))
		if err := os.WriteFile(plan.Observation, []byte(sample), 0600); err != nil {
			t.Fatal(err)
		}
	}
	admissions := time.Now()
	done := make(chan error, 1)
	go func() { done <- runLifecycle(runCtx, slog.Default(), cfg, pool, r, &w) }()
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	for r.processor.Snapshot().Duplicate != 1 {
		select {
		case <-poll.C:
		case err := <-done:
			t.Fatalf("ingest stopped before the controlled interruption: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if sharedRelease {
		var beforeRestart uint64
		if err := pool.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint").Scan(&beforeRestart); err != nil {
			t.Fatal(err)
		}
		stopObserver()
		// Supply a fresh post-restart sample before the preceding observation
		// expires. The active ingestor must count WAL from its original ticket.
		stopObserver = restartObserver()
		var observed struct {
			CumulativeWAL uint64 `json:"cumulative_wal_bytes"`
		}
		raw, err := os.ReadFile(plan.Observation)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &observed); err != nil {
			t.Fatal(err)
		}
		if minimum := beforeRestart - plan.WALBaseline; minimum == 0 || observed.CumulativeWAL < minimum {
			t.Fatalf("restarted observer lost ticket WAL: minimum=%d sampled=%d", minimum, observed.CumulativeWAL)
		}
		t.Logf("real observer restart retained cumulative ticket WAL: %d bytes", observed.CumulativeWAL)
		stopObserver()
	}
	if err := os.Remove(plan.Observation); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "bootstrap observation unavailable") {
			t.Fatalf("observer interruption must stop relay intake: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	release()
	release = nil
	if replay, err := claimBootstrapPlan(markers, plan.TicketID); err == nil {
		replay()
		t.Fatal("interrupted bootstrap ticket was accepted a second time")
	}
	counters := r.processor.Snapshot()
	if counters.Valid != 1 || counters.Duplicate != 1 || counters.Gated != 1 || w.attempts != 3 {
		t.Fatalf("unexpected intake counts: %+v, attempts=%d", counters, w.attempts)
	}
	checkpoint, err := r.eventStore.GetIngestCheckpoint(ctx, relayURL, "live", plan.checkpointGroup())
	if err != nil || checkpoint == nil || checkpoint.LastEventID == nil || *checkpoint.LastEventID != id {
		t.Fatalf("bounded checkpoint did not survive the interruption: %v", err)
	}
	regular, err := r.eventStore.GetIngestCheckpoint(ctx, relayURL, "live", "default_v1")
	if err != nil || regular != nil {
		t.Fatalf("regular cursor was written during the bootstrap: %v", err)
	}
	t.Logf("admission, observer stop and checkpoint: %v", time.Since(admissions))

	draining := time.Now()
	if sharedRelease {
		for {
			var status string
			if err := pool.QueryRow(ctx, "SELECT status FROM jobs WHERE idempotency_key=$1", jobs.JobTypeDeriveEventBundle+":"+id).Scan(&status); err != nil {
				t.Fatal(err)
			}
			if status == "succeeded" {
				break
			}
			if status == "dead" {
				t.Fatal("the assembled worker failed the bounded event")
			}
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	} else {
		queue := jobs.NewQueue(pool)
		batch, err := queue.ClaimAvailableForPool(ctx, "rehearsal", jobs.WorkerPoolLive, 2)
		if err != nil || len(batch) != 1 || batch[0].JobType != jobs.JobTypeDeriveEventBundle {
			t.Fatalf("expected one durable derivation job: jobs=%d error=%v", len(batch), err)
		}
		job := batch[0]
		if err := derivation.ProcessJob(ctx, derivation.NewHandlers(pool), derivation.Job{JobType: job.JobType, Payload: job.Payload}); err != nil {
			t.Fatal(err)
		}
		if err := queue.CompleteJob(ctx, job.ID, "rehearsal"); err != nil {
			t.Fatal(err)
		}
	}
	var lag int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE status IN ('pending','running','dead') AND worker_pool='live'").Scan(&lag); err != nil || lag != 0 {
		t.Fatalf("bootstrap drain backlog=%d err=%v", lag, err)
	}
	t.Logf("claimed derivation, projected the note and drained: %v", time.Since(draining))

	rehearseRedisNamespaces(t, ctx, token)
	search := time.Now()
	meiliCfg := meili.Config{Enabled: true, URL: meiliURL, MasterKey: dbtest.MeiliMasterKey()}
	first, err := meili.NewClient(meiliCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.EnsureIndexes(ctx); err != nil {
		t.Fatal(err)
	}
	interrupted, stop := context.WithCancel(ctx)
	stop()
	if err := first.SyncEventsBatch(interrupted, pool, []string{id}); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted indexing returned %v", err)
	}
	restarted, err := meili.NewClient(meiliCfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.SyncEventsBatch(ctx, pool, []string{id}); err != nil {
		t.Fatal(err)
	}
	results, err := meili.NewSearcher(restarted, r.eventStore).SearchNotes(ctx, token, "", nil, "", 10, 0)
	if err != nil || len(results) != 1 || !strings.Contains(string(results[0]), id) {
		t.Fatalf("search replay returned %d results; err=%v", len(results), err)
	}
	if sharedRelease {
		for _, path := range []string{"/api/v1/events/" + id, "/primal/v1/events/" + id, "/api/v1/search/notes?sort=latest&q=" + url.QueryEscape(token)} {
			verifyCutoverHTTP(t, ctx, path, id)
		}
	}
	t.Logf("cold search preparation, interrupted sync and restart: %v", time.Since(search))
	var wal, allocation, temp int64
	if err := pool.QueryRow(ctx, `
		SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint,
		       (SELECT coalesce(sum(pg_total_relation_size(oid)),0)::bigint FROM pg_class
		        WHERE relnamespace=current_schema()::regnamespace AND relkind IN ('r','m')),
		       (SELECT coalesce(sum(size),0)::bigint FROM pg_ls_tmpdir())
	`, baseline).Scan(&wal, &allocation, &temp); err != nil {
		t.Fatal(err)
	}
	t.Logf("elapsed=%v postgres_schema_bytes=%d cluster_wal_bytes=%d visible_pg_temp_at_end=%d",
		time.Since(start), allocation, wal, temp)
}

// Exercise the shipped collector against the disposable PostgreSQL container.
// The HTTP fixture supplies only the seven non-PostgreSQL control readings.
func configureRehearsalObserver(t *testing.T, ctx context.Context, pool *pgxpool.Pool, plan *bootstrapPlan) func() func() {
	t.Helper()
	container, script := os.Getenv("CUTOVER_POSTGRES_CONTAINER"), os.Getenv("CUTOVER_OBSERVER_SCRIPT")
	if container == "" || !filepath.IsAbs(script) {
		t.Fatal("the coordinated rehearsal requires the ephemeral container and observer script")
	}
	if err := pool.QueryRow(ctx, `SELECT system_identifier::text,
		pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint FROM pg_control_system()`).
		Scan(&plan.PGSystemID, &plan.WALBaseline); err != nil {
		t.Fatal(err)
	}
	plan.ExpiresAt = plan.StartsAt.Add(time.Minute)
	plan.MaxWALBytes = 100_000_000
	plan.DrainWALBytes = 10_000_000
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	plan.digest = hex.EncodeToString(sum[:])
	planPath := filepath.Join(filepath.Dir(plan.Observation), "plan.json")
	if err := os.WriteFile(planPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	metrics := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[{"value":[0,"0"]}]}}`)
	}))
	t.Cleanup(metrics.Close)
	checks := make([]map[string]any, 0, 7)
	for _, name := range []string{"cpu", "memory", "disk_io", "queue_age", "queue_depth", "api_errors", "background_idle"} {
		checks = append(checks, map[string]any{"name": name, "query": "vector(0)", "age_query": "vector(0)", "max": 0, "max_age_seconds": 10})
	}
	settings, err := json.Marshal(map[string]any{"prometheus": metrics.URL, "checks": checks})
	if err != nil {
		t.Fatal(err)
	}
	checksPath := filepath.Join(filepath.Dir(plan.Observation), "checks.json")
	if err := os.WriteFile(checksPath, settings, 0600); err != nil {
		t.Fatal(err)
	}

	return func() func() {
		t.Helper()
		launched := time.Now()
		observing, cancel := context.WithCancel(ctx)
		cmd := exec.CommandContext(observing, "python3", script, planPath, checksPath, container, plan.Observation)
		done := make(chan error, 1)
		go func() {
			output, err := cmd.CombinedOutput()
			if err != nil {
				err = fmt.Errorf("%w: %s", err, output)
			}
			done <- err
			close(done)
		}()
		stop := func() { cancel(); <-done }
		t.Cleanup(stop)
		wait, expire := context.WithTimeout(ctx, 10*time.Second)
		defer expire()
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for {
			info, err := os.Stat(plan.Observation)
			if err == nil && info.ModTime().After(launched) && plan.checkObservation(time.Now()) == nil {
				return stop
			}
			select {
			case err := <-done:
				t.Fatalf("rehearsal observer exited before producing a valid sample: %v", err)
			case <-wait.Done():
				t.Fatal("rehearsal observer did not publish a fresh ticket sample")
			case <-tick.C:
			}
		}
	}
}

func verifyCutoverHTTP(t *testing.T, ctx context.Context, path, eventID string) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:18080"+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil || res.StatusCode != http.StatusOK || !json.Valid(body) || !bytes.Contains(body, []byte(eventID)) {
		t.Fatalf("assembled API could not hydrate fixture from %s; status=%d err=%v", path, res.StatusCode, err)
	}
}

// Send signed inputs from a hermetic Nostr relay. Keep the connection idle
// after EOSE so the resource monitor must stop the real lifecycle on its own.
func rehearsalRelay(t *testing.T, events ...[]byte) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		socket, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer socket.Close()
		if err := socket.SetReadDeadline(time.Now().Add(20 * time.Second)); err != nil {
			t.Error(err)
			return
		}
		var req []json.RawMessage
		if err := socket.ReadJSON(&req); err != nil || len(req) < 3 || string(req[0]) != `"REQ"` {
			t.Errorf("expected a bootstrap subscription: %v", err)
			return
		}
		for _, raw := range events {
			if err := socket.WriteJSON([]any{"EVENT", req[1], json.RawMessage(raw)}); err != nil {
				t.Error(err)
				return
			}
		}
		if err := socket.WriteJSON([]any{"EOSE", req[1]}); err != nil {
			t.Error(err)
			return
		}
		_, _, _ = socket.ReadMessage()
	}))
}

func rehearseRedisNamespaces(t *testing.T, ctx context.Context, token string) {
	t.Helper()
	opts, err := redis.ParseURL(dbtest.RedisURL(t, "bounded bootstrap"))
	if err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(opts)
	defer client.Close()
	old, fresh := token+":old:latest", token+":fresh:latest"
	if err := client.Set(ctx, old, "historical", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if err := client.Get(ctx, fresh).Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("new epoch saw stale Redis input: %v", err)
	}
	if err := client.Set(ctx, fresh, "new", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if oldValue, err := client.Get(ctx, old).Result(); err != nil || oldValue != "historical" {
		t.Fatalf("new epoch changed the old Redis namespace: %v", err)
	}
}

func rehearsalSignedNote(t *testing.T, seed byte, createdAt int64, content string) (pubkey, id string, raw []byte) {
	t.Helper()
	key := make([]byte, 32)
	key[31] = seed
	priv, pub := btcec.PrivKeyFromBytes(key)
	pubkey = hex.EncodeToString(schnorr.SerializePubKey(pub))
	tags := [][]string{{"t", "rehearsal"}}
	canonical, err := json.Marshal([]any{0, pubkey, createdAt, 1, tags, content})
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(canonical)
	id = hex.EncodeToString(digest[:])
	signature, err := schnorr.Sign(priv, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	raw, err = json.Marshal(map[string]any{"id": id, "pubkey": pubkey, "created_at": createdAt,
		"kind": 1, "tags": tags, "content": content, "sig": hex.EncodeToString(signature.Serialize())})
	if err != nil {
		t.Fatal(err)
	}
	return pubkey, id, raw
}
