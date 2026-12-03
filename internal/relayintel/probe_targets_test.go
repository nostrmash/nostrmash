package relayintel

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestActiveProbePoolRanksTop50BeforeCooldowns(t *testing.T) {
	ctx := context.Background()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "active probe targets"), "probetargets")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_role_stats (
		    url_key, role, endpoint_url, endpoint_type, distinct_users, trust_weighted,
		    active_users, modern_users, legacy_users, computed_at
		)
		SELECT role || '-' || n, role, 'wss://' || replace(role, '_', '-') || '-' || n || '.example', 'nostr_relay',
		       101 - n, CASE WHEN n = 51 THEN 1000 ELSE 0 END, 1, 1, 0, now()
		FROM unnest(ARRAY['search', 'public_outbox', 'dm_inbox']) AS roles(role)
		CROSS JOIN generate_series(1, 52) AS relays(n)
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_registry (url_key, normalized_url, manual_policy)
		VALUES ('public_outbox-1', 'wss://public-outbox-1.example', 'blocked')
	`); err != nil {
		t.Fatal(err)
	}

	state := &probeState{globalLimit: 20, minInterval: 24 * time.Hour}
	roles := []string{RoleSearch, RolePublicOutbox, RoleDMInbox}
	if err := state.refreshProbeTargets(ctx, pool, roles); err != nil {
		t.Fatal(err)
	}
	picks, err := state.dueProbeCandidates(ctx, pool, roles)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	seen := map[string]bool{}
	for _, item := range picks {
		counts[item.capability]++
		seen[item.key] = true
	}
	for _, capability := range []string{CapSearch, CapWriteAccept, CapGiftWrapPrivate} {
		if counts[capability] != 50 {
			t.Errorf("%s candidates = %d, want 50", capability, counts[capability])
		}
	}
	if seen["search-51"] || seen["dm_inbox-51"] || seen["public_outbox-1"] || !seen["public_outbox-51"] {
		t.Fatal("popularity cutoffs or blocked relay selection were incorrect")
	}
	if len(picks) == 0 || picks[0].capability != CapSearch || picks[0].key != "search-1" {
		t.Fatal("role rotation order or adoption order was lost")
	}

	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_probe_attempts (url_key, capability, host, worker_id, lease_token, started_at)
		SELECT url_key, 'search', 'fixture.example', 'worker-a', 'attempt-' || url_key, now() - interval '2 hours'
		FROM relay_role_stats WHERE role = 'search' AND distinct_users >= 51;
		INSERT INTO relay_probe_leases (url_key, capability, host, worker_id, lease_token, expires_at)
		VALUES ('dm_inbox-1', 'giftwrap_private', 'fixture.example', 'worker-b', 'leased', now() + interval '1 minute');
		UPDATE relay_role_stats SET distinct_users = 200 WHERE url_key = 'search-51';
	`); err != nil {
		t.Fatal(err)
	}
	picks, err = state.dueProbeCandidates(ctx, pool, []string{RoleDMInbox, RoleSearch, RolePublicOutbox})
	if err != nil {
		t.Fatal(err)
	}
	if len(picks) == 0 || picks[0].key != "dm_inbox-2" {
		t.Fatal("leased relay was selected or role rotation was lost")
	}
	for _, item := range picks {
		if item.capability == CapSearch {
			t.Fatalf("cooling top 50 opened a Search slot for %s", item.key)
		}
	}

	state.targets.refreshAfter = time.Time{}
	if err := state.refreshProbeTargets(ctx, pool, roles); err != nil {
		t.Fatal(err)
	}
	picks, err = state.dueProbeCandidates(ctx, pool, roles)
	if err != nil {
		t.Fatal(err)
	}
	if len(picks) == 0 || picks[0].key != "search-51" {
		t.Fatal("updated adoption did not refresh the probe pool")
	}

	state.globalLimit = 1
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_probe_attempts (url_key, capability, host, worker_id, lease_token)
		VALUES ('outside-pool', 'retention', 'fixture.example', 'worker-b', 'hourly-budget')
	`); err != nil {
		t.Fatal(err)
	}
	picks, err = state.dueProbeCandidates(ctx, pool, roles)
	if err != nil || len(picks) != 0 {
		t.Fatalf("spent global budget left %d candidates, err=%v", len(picks), err)
	}
}

func TestActiveProbeTargetsRejectUnsafeEndpoints(t *testing.T) {
	state := &probeState{}
	for _, endpoint := range []string{
		"wss://127.0.0.1", "wss://[::1]", "wss://169.254.169.254", "wss://metadata.google.internal",
		"https://relay.example", "wss://user@relay.example", "wss://relay.example?private=value",
	} {
		if state.validProbeEndpoint(endpoint) {
			t.Errorf("unsafe endpoint may receive probes: %s", endpoint)
		}
	}
	if !state.validProbeEndpoint("wss://relay.example") {
		t.Fatal("public websocket endpoint was rejected")
	}
	if _, _, err := newProbeState(strings.Repeat("0", 64), false, 20, 24*time.Hour, false); err == nil {
		t.Fatal("zero-value signing key was accepted")
	}
}
