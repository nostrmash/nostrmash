package relayintel

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/relayprobe"
	"github.com/nostrmash/nostrmash/internal/relayregistry"
	"github.com/nostrmash/nostrmash/internal/relayurl"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCombinedRegistryOutboxPilot(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "combined relay pilot"), "combinedpilot")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name          string
		mode          string
		combined      bool
		registryFirst bool
		wantDials     int32
		wantEOSE      bool
		wantWrite     bool
		wantRead      bool
	}{
		{name: "standalone", wantDials: 3, wantEOSE: true, wantWrite: true, wantRead: true},
		{name: "recent Registry baseline remains standalone", combined: true, registryFirst: true, wantDials: 3, wantEOSE: true, wantWrite: true, wantRead: true},
		{name: "one shared handshake", combined: true, wantDials: 1, wantEOSE: true, wantWrite: true, wantRead: true},
		{name: "unrelated EOSE then refusal", mode: "restricted", combined: true, wantDials: 1, wantWrite: true, wantRead: true},
		{name: "unrelated EOSE then timeout", mode: "timeout", combined: true, wantDials: 3, wantWrite: true, wantRead: true},
		{name: "failed shared dial releases Registry baseline", mode: "dial_rejected", combined: true, wantDials: 2, wantEOSE: true},
		{name: "connection lost after baseline", mode: "drop", combined: true, wantDials: 1, wantEOSE: true},
		{name: "write authenticates then fresh anonymous read back", mode: "auth", combined: true, wantDials: 2, wantWrite: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := pool.Exec(ctx, `
				TRUNCATE relay_registry, relay_role_stats, relay_probe_attempts,
				         relay_probe_leases, relay_probe_followups, relay_capability_observations CASCADE
			`); err != nil {
				t.Fatal(err)
			}
			store := relayregistry.NewStore(pool)
			// The handler runs the competing scheduler before it answers the
			// baseline. The read has to outlast that work or the client treats
			// a slow rival as a lost connection and dials again.
			cfg := config.RelayRegistryProbingConfig{Enabled: true, Interval: 5 * time.Minute,
				MaxParallel: 1, TimeoutConnect: time.Second, TimeoutEOSE: 5 * time.Second}
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			scheduler := relayprobe.NewScheduler(logger, store, cfg)
			rival := relayprobe.NewScheduler(logger, store, cfg)
			var dials, alternatives atomic.Int32
			var once sync.Once
			var eventMu sync.Mutex
			var event map[string]any
			var baselineNanos atomic.Int64
			var rivalWait sync.WaitGroup
			var rivalMu sync.Mutex
			var rivalErr error
			compete := tt.combined && !tt.registryFirst && tt.mode != "dial_rejected"
			if compete {
				rivalWait.Add(1)
			}
			upgrader := websocket.Upgrader{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/registry-only" && dials.Add(1) == 1 && tt.mode == "dial_rejected" {
					http.Error(w, "upgrade refused", http.StatusForbidden)
					return
				}
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				if r.URL.Path == "/registry-only" {
					alternatives.Add(1)
				}
				authenticated := false
				for {
					var frame []any
					if err := conn.ReadJSON(&frame); err != nil {
						return
					}
					switch frame[0] {
					case "REQ":
						sub := frame[1]
						filter := frame[2].(map[string]any)
						if _, baseline := filter["kinds"]; baseline {
							if r.URL.Path == "/registry-only" {
								_ = conn.WriteJSON([]any{"EOSE", sub})
								continue
							}
							if compete {
								// Registry competes while Manager owns the baseline.
								// Record the result here and report it on the test
								// goroutine. t.Errorf from this request races the
								// subtest ending and the next subtest's TRUNCATE.
								once.Do(func() {
									defer rivalWait.Done()
									if err := rival.RunOnce(ctx); err != nil {
										rivalMu.Lock()
										rivalErr = fmt.Errorf("competing scheduler: %v", err)
										rivalMu.Unlock()
										return
									}
									var competingToken string
									err := pool.QueryRow(ctx, `
										SELECT claim_relay_probe(url_key, capability, host, 'other-worker', 20, 1, 120)
										FROM relay_probe_leases WHERE capability = 'write_accept'
									`).Scan(&competingToken)
									if err != nil || competingToken != "" {
										rivalMu.Lock()
										rivalErr = fmt.Errorf("competing Manager lease=%q error=%v", competingToken, err)
										rivalMu.Unlock()
									}
								})
							}
							_ = conn.WriteJSON([]any{"EOSE", "unrelated"})
							switch tt.mode {
							case "restricted":
								_ = conn.WriteJSON([]any{"CLOSED", sub, "restricted: anonymous reads disabled"})
							case "timeout":
							case "auth":
								_ = conn.WriteJSON([]any{"AUTH", "baseline-challenge"})
								_ = conn.WriteJSON([]any{"CLOSED", sub, "auth-required: baseline requires authentication"})
							default:
								baselineNanos.Store(time.Now().UnixNano())
								_ = conn.WriteJSON([]any{"EOSE", sub})
								if tt.mode == "drop" {
									return
								}
							}
							continue
						}
						if tt.mode == "auth" && !authenticated {
							_ = conn.WriteJSON([]any{"CLOSED", sub, "auth-required: anonymous read-back disabled"})
							continue
						}
						eventMu.Lock()
						if event != nil {
							_ = conn.WriteJSON([]any{"EVENT", sub, event})
						}
						eventMu.Unlock()
						_ = conn.WriteJSON([]any{"EOSE", sub})
					case "EVENT":
						candidate := frame[1].(map[string]any)
						if tt.mode == "auth" && !authenticated {
							_ = conn.WriteJSON([]any{"OK", candidate["id"], false, "auth-required: sign in"})
							continue
						}
						eventMu.Lock()
						event = candidate
						eventMu.Unlock()
						_ = conn.WriteJSON([]any{"OK", candidate["id"], true, ""})
					case "AUTH":
						authenticated = true
						_ = conn.WriteJSON([]any{"OK", frame[1].(map[string]any)["id"], true, ""})
					}
				}
			}))
			defer func() {
				if compete {
					finished := make(chan struct{})
					go func() {
						rivalWait.Wait()
						close(finished)
					}()
					select {
					case <-finished:
					case <-time.After(30 * time.Second):
						t.Errorf("competing scheduler did not finish")
					}
					rivalMu.Lock()
					err := rivalErr
					rivalMu.Unlock()
					if err != nil {
						t.Error(err)
					}
				}
				server.Close()
			}()
			endpoint := "ws" + strings.TrimPrefix(server.URL, "http")
			key := relayurl.CanonicalKey(endpoint)
			otherURL := endpoint + "/registry-only"
			otherKey := relayurl.CanonicalKey(otherURL)
			if err := store.UpsertDiscoveredRelay(ctx, key, endpoint, 50, 0); err != nil {
				t.Fatal(err)
			}
			if err := store.UpsertSeedRelay(ctx, otherKey, otherURL); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `
				INSERT INTO relay_role_stats (url_key, role, endpoint_url, endpoint_type, distinct_users,
				    trust_weighted, active_users, modern_users, legacy_users, computed_at)
				VALUES ($1, 'public_outbox', $2, 'nostr_relay', 50, 0, 0, 50, 0, now())
			`, key, endpoint); err != nil {
				t.Fatal(err)
			}
			state, _, err := newProbeState(fmt.Sprintf("%064x", 10), true, 1, time.Hour, false)
			if err != nil {
				t.Fatal(err)
			}
			if !tt.combined || tt.registryFirst {
				if err := scheduler.RunOnce(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if tt.combined {
				state.baseline = scheduler.ClaimDueOutboxBaseline
			}
			if ran, err := state.probePrimary(ctx, pool); !ran || err != nil {
				t.Fatalf("ran=%v err=%v", ran, err)
			}
			if tt.mode == "dial_rejected" {
				rec, err := store.GetRelay(ctx, key)
				if err != nil || rec.LastProbeAt != nil {
					t.Fatalf("protected dial failure supplied Registry evidence: probe=%v error=%v", rec.LastProbeAt, err)
				}
				if err := scheduler.RunOnce(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if dials.Load() != tt.wantDials || alternatives.Load() != 1 {
				t.Fatalf("shared endpoint dials=%d, want %d; standalone-only endpoint dials=%d", dials.Load(), tt.wantDials, alternatives.Load())
			}

			rec, err := store.GetRelay(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			observations, err := store.ListRecentObservations(ctx, key, 5)
			if err != nil {
				t.Fatal(err)
			}
			if len(observations) != 1 || !observations[0].ConnectOK || rec.LastEOSEOK == nil ||
				*rec.LastEOSEOK != tt.wantEOSE || !rec.LastProbeAt.Equal(observations[0].ProbedAt) {
				t.Fatalf("Registry result=%+v observations=%+v", rec, observations)
			}
			baselineOn := time.Unix(0, baselineNanos.Load())
			if tt.wantEOSE && (rec.LastProbeAt.Before(baselineOn.Truncate(time.Microsecond)) || time.Since(*rec.LastProbeAt) > 5*time.Second) {
				t.Fatalf("Registry freshness: baseline=%s, observed=%s", baselineOn, rec.LastProbeAt)
			}
			service := NewService(pool, Options{AllowPrivateNetwork: true})
			manager, err := service.Capabilities(ctx, endpoint)
			if err != nil {
				t.Fatal(err)
			}
			if manager.Capabilities[CapConnect].Status != StatusObserved ||
				(manager.Capabilities[CapRead].Status == StatusObserved) != tt.wantEOSE ||
				(manager.Capabilities[CapWriteAccept].Status == StatusVerified) != tt.wantWrite ||
				(manager.Capabilities[CapWriteRetrieve].Status == StatusVerified) != tt.wantRead {
				t.Fatalf("Manager capabilities=%+v", manager.Capabilities)
			}
			if tt.wantRead && manager.Capabilities[CapWriteRetrieve].ObservedAt.Before(*manager.Capabilities[CapWriteAccept].ObservedAt) {
				t.Fatalf("separate signed evidence has reversed timestamps")
			}
			var status string
			var attempts, followups int
			if err := pool.QueryRow(ctx, `
				SELECT count(*), min(status), (SELECT count(*) FROM relay_probe_followups)
				FROM relay_probe_attempts
			`).Scan(&attempts, &status, &followups); err != nil {
				t.Fatal(err)
			}
			if attempts != 1 || status == "started" || (followups == 1) != tt.wantWrite {
				t.Fatalf("Manager attempts=%d status=%s retention=%d", attempts, status, followups)
			}
			t.Logf("%d dials, Registry read=%v, outbox accepted=%v, read back=%v, budget claims=%d",
				dials.Load(), tt.wantEOSE, tt.wantWrite, tt.wantRead, attempts)
		})
	}
}
