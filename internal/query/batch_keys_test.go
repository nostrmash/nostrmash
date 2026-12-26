package query

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

func batchSnapshot(t *testing.T, entity string) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for _, line := range strings.Split(fallbackMetricsBody(t), "\n") {
		if !strings.HasPrefix(line, "nostrmash_lookup_batch_keys_total{") || !strings.Contains(line, "entity=\""+entity+"\"") || !strings.Contains(line, "origin=\"primal\"") {
			continue
		}
		_, tail, ok := strings.Cut(line, "result=\"")
		result, _, _ := strings.Cut(tail, "\"")
		n, err := strconv.ParseFloat(strings.Fields(line)[1], 64)
		if !ok || err != nil || result == "" {
			t.Fatalf("bad series %q", line)
		}
		counts[result] += int(n)
	}
	return counts
}

func checkBatchKeys(t *testing.T, entity string, want map[string]int, run func()) {
	t.Helper()
	before := batchSnapshot(t, entity)
	run()
	after := batchSnapshot(t, entity)
	terminals := 0
	for k, n := range after {
		delta := n - before[k]
		if k != "started" {
			terminals += delta
		}
		if delta != want[k] {
			t.Fatalf("%s delta %d, want %d", k, delta, want[k])
		}
	}
	if terminals != want["started"] || after["started"]-before["started"] != terminals {
		t.Fatalf("start/terminal mismatch: %v %v", before, after)
	}
}

func TestBatchKeysCountNormalizedResultsOnce(t *testing.T) {
	ctx := readmodel.WithLookupOrigin(t.Context(), readmodel.LookupOriginPrimal)
	keys := []string{"local", " remote ", "remote", "unknown", ""}
	reader := fakeReader{
		getEventRawsByIDsFn: func(context.Context, []string) (map[string]json.RawMessage, error) {
			return map[string]json.RawMessage{"local": json.RawMessage("{}")}, nil
		},
		getProfilesByPubkeysFn: func(context.Context, []string) (map[string]store.ProfileProjection, error) {
			return map[string]store.ProfileProjection{"local": {Pubkey: "local"}}, nil
		},
	}
	tries := 0
	fallback := fakeFallbackReader{
		fetchEventsByIDsFn: func(context.Context, []string) (map[string]json.RawMessage, error) {
			tries++
			if tries == 2 {
				return nil, readmodel.ErrFallbackLookupBusy
			}
			return map[string]json.RawMessage{"remote": json.RawMessage("{}"), "extra": json.RawMessage("{}")}, nil
		},
		fetchProfilesByPubkeysFn: func(context.Context, []string) (map[string]readmodel.ObservedProfile, error) {
			return map[string]readmodel.ObservedProfile{"remote": {Profile: readmodel.Profile{Pubkey: "remote"}}}, nil
		},
	}
	policy := fallbackPolicyRuntime{mode: trustModeOpen, maxAttempts: 1}
	events := eventService{reader: reader, fallback: fallback, policy: policy}
	profiles := profileService{reader: reader, fallback: fallback, policy: policy}
	partial := map[string]int{"started": 3, "local_hit": 1, "relay_hit": 1, "relay_unconfirmed": 1}
	checkBatchKeys(t, "event", partial, func() {
		out, err := events.GetEventBatch(ctx, keys)
		if err != nil || len(out) != 2 {
			t.Fatalf("event response %d %v", len(out), err)
		}
	})
	checkBatchKeys(t, "profile", partial, func() {
		out, err := profiles.GetProfiles(ctx, keys)
		if err != nil || len(out.Profiles) != 2 {
			t.Fatalf("profile response %d %v", len(out.Profiles), err)
		}
	})
	// The current query discards accumulated results on any failed attempt.
	// Record what actually escaped the query boundary and leave retries alone.
	tries = 0
	events.policy.maxAttempts = 2
	checkBatchKeys(t, "event", map[string]int{"started": 3, "local_hit": 1, "busy": 2}, func() {
		out, err := events.GetEventBatch(ctx, keys)
		if err != nil || len(out) != 1 || tries != 2 {
			t.Fatalf("unexpected retry outcome %d %d %v", tries, len(out), err)
		}
	})
	profiles.policy.mode = trustModeTrustedOnly
	checkBatchKeys(t, "profile", map[string]int{"started": 3, "local_hit": 1, "policy_miss": 2}, func() { _, _ = profiles.GetProfiles(ctx, keys) })
	events.fallback = nil
	checkBatchKeys(t, "event", map[string]int{"started": 3, "local_hit": 1, "fallback_disabled": 2}, func() { _, _ = events.GetEventBatch(ctx, keys) })
	reader.getEventRawsByIDsFn = func(context.Context, []string) (map[string]json.RawMessage, error) {
		return nil, errors.New("reader failure")
	}
	events.reader = reader
	checkBatchKeys(t, "event", map[string]int{"started": 3, "local_error": 3}, func() { _, _ = events.GetEventBatch(ctx, keys) })
}
