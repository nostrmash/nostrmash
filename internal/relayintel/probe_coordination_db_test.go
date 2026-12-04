package relayintel

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/relayurl"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestActiveProbeDefersOnlyFreshRegistryDialFailures(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "probe coordination"), "probecoord")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name      string
		code      string
		age       time.Duration
		newerDial bool
		wantFirst bool
	}{
		{name: "fresh explicit failure", code: "connect_failed"},
		{name: "stale failure", code: "connect_failed", age: 3 * time.Minute, wantFirst: true},
		{name: "later successful dial", code: "connect_failed", newerDial: true, wantFirst: true},
		{name: "no evidence", wantFirst: true},
		{name: "anonymous subscription denied", code: "subscription_closed", wantFirst: true},
		{name: "authentication required", code: "auth_required", wantFirst: true},
		{name: "payment required", code: "payment_required", wantFirst: true},
		{name: "EOSE timeout", code: "eose_timeout", wantFirst: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := pool.Exec(ctx, `
				TRUNCATE relay_registry, relay_role_stats, relay_probe_attempts,
				         relay_probe_leases, relay_capability_observations CASCADE
			`); err != nil {
				t.Fatal(err)
			}
			var first, second atomic.Int32
			upgrader := websocket.Upgrader{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				if r.URL.Path == "/first" {
					first.Add(1)
				} else {
					second.Add(1)
				}
			}))
			defer server.Close()
			firstURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/first"
			secondURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/second"
			firstKey, secondKey := relayurl.CanonicalKey(firstURL), relayurl.CanonicalKey(secondURL)
			exec := func(statement string, args ...any) {
				t.Helper()
				if _, err := pool.Exec(ctx, statement, args...); err != nil {
					t.Fatal(err)
				}
			}
			exec(`INSERT INTO relay_registry (url_key, normalized_url) VALUES ($1, $2), ($3, $4)`,
				firstKey, firstURL, secondKey, secondURL)
			exec(`
				INSERT INTO relay_role_stats (url_key, role, endpoint_url, endpoint_type, distinct_users,
				    trust_weighted, active_users, modern_users, legacy_users, computed_at)
				VALUES ($1, 'public_outbox', $2, 'nostr_relay', 50, 0, 0, 50, 0, now()),
				       ($3, 'public_outbox', $4, 'nostr_relay', 20, 0, 0, 20, 0, now())
			`, firstKey, firstURL, secondKey, secondURL)
			if tt.code != "" {
				exec(`
					INSERT INTO relay_probe_observations (url_key, probed_at, connect_ok, error_code)
					VALUES ($1, now() - make_interval(secs => $2::int), $3, $4)
				`, firstKey, int(tt.age.Seconds())+1, tt.code != "connect_failed", tt.code)
			}
			if tt.newerDial {
				exec(`INSERT INTO relay_probe_observations (url_key, connect_ok, error_code) VALUES ($1, true, 'eose_timeout')`, firstKey)
			}
			state, _, err := newProbeState(fmt.Sprintf("%064x", 9), true, 1, time.Hour, false)
			if err != nil {
				t.Fatal(err)
			}
			if ran, err := state.probePrimary(ctx, pool); !ran || err != nil {
				t.Fatalf("probe ran=%v error=%v", ran, err)
			}
			wantKey, wantFirst, wantSecond := secondKey, int32(0), int32(1)
			if tt.wantFirst {
				wantKey, wantFirst, wantSecond = firstKey, 1, 0
			}
			var gotKey string
			var attempts int
			if err := pool.QueryRow(ctx, `SELECT min(url_key), count(*) FROM relay_probe_attempts`).Scan(&gotKey, &attempts); err != nil {
				t.Fatal(err)
			}
			if attempts != 1 || gotKey != wantKey || first.Load() != wantFirst || second.Load() != wantSecond {
				t.Fatalf("attempts=%d key=%s, want %s; first=%d second=%d", attempts, gotKey, wantKey, first.Load(), second.Load())
			}
		})
	}
}
