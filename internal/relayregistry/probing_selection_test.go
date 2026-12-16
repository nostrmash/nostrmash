package relayregistry_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/relayregistry"
)

// TestListRelaysForProbing_SplitsBudgetAndRotatesByStaleness locks in the two
// selection properties whose absence froze relay discovery in production:
//
//  1. Candidates get a share of every cycle's budget even when the live tier
//     (probation/active/pinned) has more than enough relays to fill it.
//  2. Within a pool, staleness beats popularity: a freshly-probed relay must
//     yield its slot to a stale one regardless of ref counts. (The previous
//     ordering put popularity first, so the same top-N most-referenced
//     relays were re-probed every cycle forever.)
func TestListRelaysForProbing_SplitsBudgetAndRotatesByStaleness(t *testing.T) {
	pool, ctx := setupRelayRegistryPool(t)
	s := relayregistry.NewStore(pool)

	now := time.Now().UTC()
	insert := func(urlKey, state string, refCount int, lastProbeAt *time.Time) {
		t.Helper()
		if _, err := pool.Exec(ctx, `
			INSERT INTO relay_registry (
				url_key, normalized_url, source_seed, source_manual,
				manual_policy, admission_state, distinct_user_ref_count, last_probe_at
			) VALUES ($1, 'wss://' || $1, FALSE, FALSE, 'none', $2, $3, $4)
		`, urlKey, state, refCount, lastProbeAt); err != nil {
			t.Fatalf("insert relay %s: %v", urlKey, err)
		}
	}
	recent := now.Add(-1 * time.Minute)
	stale := now.Add(-24 * time.Hour)

	// Live pool: the popular relay was just probed, the unpopular one is
	// stale. More live relays than the live budget (2 of limit 4).
	insert("live.popular.fresh", "probation", 1000, &recent)
	insert("live.unpopular.stale", "probation", 1, &stale)
	insert("live.mid.fresh", "active", 500, &recent)

	// Discovery pool: never-probed candidates plus a freshly probed one.
	insert("cand.never.a", "candidate", 10, nil)
	insert("cand.never.b", "candidate", 5, nil)
	insert("cand.fresh", "candidate", 2000, &recent)

	relays, err := s.ListRelaysForProbing(ctx, 0, 2, 2, now)
	if err != nil {
		t.Fatalf("list relays for probing: %v", err)
	}
	got := make(map[string]bool, len(relays))
	for _, r := range relays {
		got[r.URLKey] = true
	}
	if len(relays) != 4 {
		t.Fatalf("expected 4 relays, got %d (%v)", len(relays), got)
	}
	// Live budget (2): stalest first regardless of popularity.
	if !got["live.unpopular.stale"] {
		t.Fatalf("stale live relay must be selected over fresh popular ones, got %v", got)
	}
	// Discovery budget (2): never-probed candidates beat the fresh popular one.
	if !got["cand.never.a"] || !got["cand.never.b"] {
		t.Fatalf("never-probed candidates must fill the discovery budget, got %v", got)
	}
	if got["cand.fresh"] {
		t.Fatalf("freshly-probed candidate must not displace never-probed ones, got %v", got)
	}
}

func TestActiveProbeDeadlinesAndCandidateRotation(t *testing.T) {
	pool, ctx := setupRelayRegistryPool(t)
	store := relayregistry.NewStore(pool)
	const interval = 5 * time.Minute
	const freshness = 30 * time.Minute
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	seen := map[string]time.Time{}
	counts := map[string]int{}
	for _, group := range []struct {
		state string
		count int
	}{{"active", 8}, {"probation", 20}, {"candidate", 20}} {
		for i := 0; i < group.count; i++ {
			key := fmt.Sprintf("%s-%02d", group.state, i)
			var probe *time.Time
			if group.state == "active" {
				last := start.Add(-18 * time.Minute)
				seen[key], probe = last, &last
			}
			if _, err := pool.Exec(ctx, `INSERT INTO relay_registry
				(url_key, normalized_url, admission_state, last_probe_at)
				VALUES ($1, 'wss://' || $1, $2, $3)`, key, group.state, probe); err != nil {
				t.Fatal(err)
			}
		}
	}
	selectDue := func(s *relayregistry.Store, now time.Time) []relayregistry.RelayRecord {
		t.Helper()
		records, err := s.ListRelaysForProbing(ctx, 3, 1, 1, now.Add(-interval))
		if err != nil {
			t.Fatal(err)
		}
		return records
	}
	for cycle := 0; cycle < 20; cycle++ {
		now := start.Add(time.Duration(cycle) * interval)
		for i := 0; i < 8; i++ {
			key := fmt.Sprintf("active-%02d", i)
			if now.Sub(seen[key]) >= freshness {
				t.Fatalf("cycle %d missed freshness for %s", cycle, key)
			}
		}
		records := selectDue(store, now)
		states := []string{}
		for _, record := range records {
			states = append(states, string(record.AdmissionState))
			status := "ok"
			if record.URLKey == "active-00" {
				status = "connect_failed"
			}
			if _, err := pool.Exec(ctx, `UPDATE relay_registry SET last_probe_at=$2,
				last_probe_status=$3 WHERE url_key=$1`, record.URLKey, now, status); err != nil {
				t.Fatal(err)
			}
			seen[record.URLKey] = now
			counts[record.URLKey]++
		}
		if !slices.Equal(states, []string{"active", "active", "active", "probation", "candidate"}) {
			t.Fatalf("cycle %d probe ordering: %v", cycle, states)
		}
		if cycle == 0 {
			// Simulate an immediate process restart after finishing the probes.
			store = relayregistry.NewStore(pool)
			for _, relay := range selectDue(store, now) {
				if counts[relay.URLKey] != 0 {
					t.Fatalf("restart selected a probe just completed: %s", relay.URLKey)
				}
			}
		}
	}
	for i := 0; i < 20; i++ {
		for _, state := range []string{"probation", "candidate"} {
			key := fmt.Sprintf("%s-%02d", state, i)
			if counts[key] != 1 {
				t.Fatalf("expected one chance for %s, got %d", key, counts[key])
			}
		}
	}
}
