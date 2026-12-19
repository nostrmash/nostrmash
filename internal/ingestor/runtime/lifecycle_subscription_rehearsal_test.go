package runtime

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/ingestor/relay"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestLifecycleRelaySubscriptionsResumeIndependently(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "lifecycle relay checkpoints"), "lifecycle_trial")
	if err := store.Migrate(ctx, pool, "lifecycle-relay-checkpoint"); err != nil {
		t.Fatal(err)
	}
	policy, err := config.ResolveLifecyclePolicy([]byte(`{"version":1,"generation":1,"preset":"balanced",
		"capacity":{"postgres_bytes":12000000000,"search_bytes":5000000000,"free_reserve_bytes":1000000000},
		"features":{"polls_and_goals":false,"primal_compatibility":false},
		"acquisition":{"0":"current_state","1068":"disabled"}}`))
	if err != nil {
		t.Fatal(err)
	}
	s := store.NewPostgresStore(pool)
	trial, err := s.InstallLifecycleRehearsal(ctx, nil, policy, nil)
	if err != nil {
		t.Fatal(err)
	}
	primary, census, primaryGroup := trial.LiveSubscription()
	censusGroup := trial.CensusCheckpointGroup()
	primaryTracker, err := live.NewCheckpointTracker(nil, trial, primaryGroup, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	censusTracker, err := live.NewCheckpointTracker(nil, trial, censusGroup, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	const relayURL = "wss://retention.example"
	primaryResume, err := live.NewResumeSinceResolver(trial, primaryGroup, 600, 5)
	if err != nil {
		t.Fatal(err)
	}
	censusResume, err := live.NewResumeSinceResolver(trial, censusGroup, 600, 5)
	if err != nil {
		t.Fatal(err)
	}
	processor, err := live.NewProcessor(nil, s, nostr.Options{})
	if err != nil {
		t.Fatal(err)
	}
	processor.SetCheckpointWriter(primaryTracker)
	processor.SetLifecycleRehearsal(trial, censusTracker)

	now := time.Now().UTC()
	profileAt, countAt, delayedAt := now.Unix()-120, now.Unix()-30, now.Unix()-80
	_, _, profile := rehearsalSignedEvent(t, 12, profileAt, 0, `{"name":"checkpoint profile"}`)
	_, countID, count := rehearsalSignedEvent(t, 13, countAt, 1244, "census only")
	_, disabledID, disabled := rehearsalSignedEvent(t, 14, now.Unix()-5, 1068, "disabled poll")
	_, mismatchID, mismatched := rehearsalSignedEvent(t, 15, now.Unix()-10, 1, "canonical on a mismatched subscription")
	_, delayedID, delayed := rehearsalSignedEvent(t, 16, delayedAt, 1, "later relay delivery of an earlier note")

	type filter struct {
		Kinds []int `json:"kinds"`
		Since int64 `json:"since"`
	}
	connect := func(reconnect bool, expectedEvents int) {
		t.Helper()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			upgrader := websocket.Upgrader{}
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer ws.Close()
			_ = ws.SetReadDeadline(time.Now().Add(10 * time.Second))
			var ids [2]json.RawMessage
			var filters [2]filter
			for lane := range ids {
				var req []json.RawMessage
				if err := ws.ReadJSON(&req); err != nil || len(req) != 3 || string(req[0]) != `"REQ"` {
					t.Errorf("invalid relay request: %s (%v)", req, err)
					return
				}
				ids[lane] = req[1]
				if err := json.Unmarshal(req[2], &filters[lane]); err != nil {
					t.Error(err)
					return
				}
			}
			if !slices.Equal(filters[0].Kinds, primary) || !slices.Equal(filters[1].Kinds, census) || slices.Contains(filters[0].Kinds, 1068) {
				t.Errorf("unexpected filters: %+v", filters)
			}
			send := func(lane int, payload []byte) {
				if err := ws.WriteJSON([]any{"EVENT", ids[lane], json.RawMessage(payload)}); err != nil {
					t.Error(err)
				}
			}
			if reconnect {
				if filters[0].Since != profileAt-5 || filters[1].Since != countAt-5 {
					t.Errorf("wrong resume times: %+v", filters)
				}
				if filters[0].Since <= delayedAt {
					send(0, delayed)
				}
				if filters[1].Since <= countAt {
					send(1, count)
				}
			} else {
				send(0, profile)
				send(1, count)
				send(0, disabled)
				send(1, mismatched)
			}
			_, _, _ = ws.ReadMessage()
		}))
		defer server.Close()
		connector := relay.NostrConnector{Kinds: primary, CensusKinds: census, FilterGroup: primaryGroup,
			SinceResolver: fixtureRelayResume{primaryResume, relayURL}, CensusSinceResolver: fixtureRelayResume{censusResume, relayURL}}
		loopback := fixtureRelayConnector{connector, "ws" + strings.TrimPrefix(server.URL, "http")}
		processed := make(chan error, expectedEvents)
		handle := func(ctx context.Context, relayURL string, payload []byte) error {
			err := processor.Handle(ctx, relayURL, payload)
			select {
			case processed <- err:
			case <-ctx.Done():
			}
			return err
		}
		var run func(context.Context)
		if reconnect {
			provider := relay.DesiredSetFunc(func(context.Context) ([]string, error) { return []string{relayURL}, nil })
			reconciler := relay.NewReconciler(slog.Default(), loopback, handle, primaryTracker, provider,
				relay.ReconcilerConfig{Guarded: true, DynamicSlots: 1, AwaitDial: func(ctx context.Context) error { return ctx.Err() }})
			run = reconciler.Run
		} else {
			manager, err := relay.NewManager(relay.Config{Relays: []string{relayURL}, Allowlist: []string{relayURL}, StatusSink: primaryTracker}, loopback, handle, nil)
			if err != nil {
				t.Fatal(err)
			}
			run = manager.Start
		}
		loopCtx, stop := context.WithTimeout(ctx, 3*time.Second)
		done := make(chan struct{})
		go func() {
			defer close(done)
			run(loopCtx)
		}()
		defer func() { stop(); <-done }()
		for range expectedEvents {
			select {
			case err := <-processed:
				if err != nil {
					t.Fatal(err)
				}
			case <-loopCtx.Done():
				t.Fatal("relay did not deliver the expected signed events")
			}
		}
		for _, tracker := range []*live.CheckpointTracker{primaryTracker, censusTracker} {
			if err := tracker.FlushRelay(ctx, relayURL); err != nil {
				t.Fatal(err)
			}
		}
	}
	connect(false, 4)
	connect(true, 2)
	var canonical, observed int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE id=ANY($1)`, []string{countID, disabledID}).Scan(&canonical); err != nil || canonical != 0 {
		t.Fatalf("census or disabled payload became canonical: %d %v", canonical, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE id=ANY($1)`, []string{mismatchID, delayedID}).Scan(&canonical); err != nil || canonical != 2 {
		t.Fatalf("matching or mismatched note lost: %d %v", canonical, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM kind_census_events WHERE event_id=$1`, countID).Scan(&observed); err != nil || observed != 1 {
		t.Fatalf("census observation not counted once: %d %v", observed, err)
	}
}

type fixtureRelayResume struct {
	resolver relay.SinceResolver
	public   string
}

func (r fixtureRelayResume) ResolveSince(ctx context.Context, _ string) (relay.SinceResolution, error) {
	return r.resolver.ResolveSince(ctx, r.public)
}

type fixtureRelayConnector struct {
	connector relay.NostrConnector
	loopback  string
}

func (c fixtureRelayConnector) Connect(ctx context.Context, _ string) (relay.Connection, error) {
	return c.connector.Connect(ctx, c.loopback)
}
