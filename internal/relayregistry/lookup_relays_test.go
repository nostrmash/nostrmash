package relayregistry_test

import (
	"reflect"
	"testing"

	"github.com/nostrmash/nostrmash/internal/relayregistry"
)

func TestListFastHealthyLookupRelays_OrdersByLatencyNotScore(t *testing.T) {
	pool, ctx := setupRelayRegistryPool(t)
	s := relayregistry.NewStore(pool)

	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_registry (
			url_key, normalized_url, admission_state, manual_policy, score,
			last_probe_status, last_connect_ok, last_eose_ok,
			avg_connect_latency_ms, avg_eose_latency_ms, last_probe_at
		) VALUES
			('slow-popular', 'wss://relay.primal.net', 'active', 'none', 900,
			 'ok', TRUE, TRUE, 599, 40, now()),
			('fast-mom', 'wss://nostr.mom', 'active', 'none', 50,
			 'ok', TRUE, TRUE, 7, 1, now()),
			('directory', 'wss://purplepag.es', 'active', 'none', 134,
			 'ok', TRUE, TRUE, 91, 27, now()),
			('blocked-fast', 'wss://blocked.example', 'active', 'blocked', 10,
			 'ok', TRUE, TRUE, 1, 1, now()),
			('candidate-fast', 'wss://candidate.example', 'candidate', 'none', 10,
			 'ok', TRUE, TRUE, 2, 1, now()),
			('healthy-pinned', 'wss://twinkle.lol', 'pinned', 'none', 20,
			 'ok', TRUE, TRUE, 100, 94, now()),
			('flaky-connect-only', 'wss://flaky.example', 'active', 'none', 999,
			 'eose_timeout', TRUE, FALSE, 1, NULL, now()),
			('stale-probe', 'wss://stale.example', 'active', 'none', 999,
			 'ok', TRUE, TRUE, 1, 1, now() - interval '1 hour')
	`); err != nil {
		t.Fatalf("seed lookup relays: %v", err)
	}

	got, err := s.ListFastHealthyLookupRelays(ctx, 3)
	if err != nil {
		t.Fatalf("list fast healthy lookup relays: %v", err)
	}
	// flaky-connect-only must never appear: its most recent probe failed EOSE,
	// so it has no real avg_eose_latency_ms despite a high popularity score.
	want := []string{"wss://nostr.mom", "wss://purplepag.es", "wss://twinkle.lol", "wss://relay.primal.net"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v want %#v", got, want)
	}
}

func TestListFastHealthyLookupRelays_ExcludesNeverProbedRelays(t *testing.T) {
	pool, ctx := setupRelayRegistryPool(t)
	s := relayregistry.NewStore(pool)

	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_registry (
			url_key, normalized_url, admission_state, manual_policy, score
		) VALUES
			('never-probed', 'wss://never-probed.example', 'active', 'none', 500)
	`); err != nil {
		t.Fatalf("seed never-probed relay: %v", err)
	}

	got, err := s.ListFastHealthyLookupRelays(ctx, 3)
	if err != nil {
		t.Fatalf("list fast healthy lookup relays: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("expected never-probed relay to be excluded, got %#v", got)
	}
}

func TestProbeOKRelaySetIncludesHealthyRelaysOutsideTheLiveSet(t *testing.T) {
	pool, ctx := setupRelayRegistryPool(t)
	s := relayregistry.NewStore(pool)
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_registry (
			url_key, normalized_url, admission_state, manual_policy,
			last_probe_status, last_eose_ok
		) VALUES
			('ok', 'wss://no.str.cr', 'candidate', 'none', 'ok', TRUE),
			('blocked', 'wss://blocked.example', 'active', 'blocked', 'ok', TRUE),
			('flaky', 'wss://flaky.example', 'active', 'none', 'eose_timeout', FALSE)
	`); err != nil {
		t.Fatalf("seed probe rows: %v", err)
	}
	got, err := s.ProbeOKRelaySet(ctx, []string{
		"wss://no.str.cr",
		"wss://blocked.example",
		"wss://flaky.example",
		"wss://missing.example",
	})
	if err != nil {
		t.Fatalf("probe-ok relays: %v", err)
	}
	if _, ok := got["wss://no.str.cr"]; !ok || len(got) != 1 {
		t.Fatalf("probe-ok = %#v", got)
	}
}

func TestGuardedLiveSelectionPrefersUntriedRelaysOverRepeatedFailures(t *testing.T) {
	pool, ctx := setupRelayRegistryPool(t)
	if _, err := pool.Exec(ctx, `
		INSERT INTO relay_registry (
			url_key, normalized_url, admission_state, manual_policy, score,
			last_probe_status, last_eose_ok, last_probe_at
		) VALUES
			('pinned', 'wss://pinned.example', 'pinned', 'pinned', 10, 'ok', true, now()),
			('failed', 'wss://failed.example', 'active', 'none', 900, 'ok', true, now()),
			('different-group', 'wss://different.example', 'active', 'none', 800, 'ok', true, now()),
			('known-progress', 'wss://progress.example', 'active', 'none', 700, 'ok', true, now()),
			('untried', 'wss://untried.example', 'active', 'none', 50, 'ok', true, now()),
			('stale-probe', 'wss://stale.example', 'active', 'none', 9000, 'ok', true, now() - interval '31 minutes'),
			('blocked', 'wss://blocked.example', 'active', 'blocked', 9000, 'ok', true, now());
		INSERT INTO ingest_checkpoints (
			relay_url, mode, filter_group, status, last_progress_at, last_error_at, reconnect_count
		) VALUES
			('wss://failed.example', 'live', 'default_v1', 'disconnected', NULL, now(), 17),
			('wss://different.example', 'live', 'other', 'disconnected', NULL, now(), 17),
			('wss://progress.example', 'live', 'default_v1', 'disconnected', now(), now(), 17);
	`); err != nil {
		t.Fatal(err)
	}
	s := relayregistry.NewStore(pool)
	got, err := s.ListGuardedLiveRelays(ctx, "default_v1")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"wss://pinned.example", "wss://different.example", "wss://progress.example", "wss://untried.example", "wss://failed.example"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}
