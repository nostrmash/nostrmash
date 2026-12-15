package runtime

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
)

func TestBootstrapReplayRequiresAnUnspentPlanAndAnIdleEpoch(t *testing.T) {
	dir := t.TempDir()
	first, second := "first.json", "second.json"
	release, err := claimBootstrapPlan(dir, first)
	if err != nil {
		t.Fatal(err)
	}
	if newRelease, err := claimBootstrapPlan(dir, second); err == nil {
		newRelease()
		t.Fatal("concurrent plan claimed the same epoch directory")
	}
	release()
	if newRelease, err := claimBootstrapPlan(dir, first); err == nil {
		newRelease()
		t.Fatal("restart reused an already spent plan")
	}
	release, err = claimBootstrapPlan(dir, second)
	if err != nil {
		t.Fatal(err)
	}
	release()
}

func TestBootstrapBudgetStopsBeforeAnotherHandlerWrite(t *testing.T) {
	now := time.Now()
	obs := filepath.Join(t.TempDir(), "sample.json")
	plan := bootstrapPlan{Epoch: "new", Observation: obs, StartsAt: now.Add(-time.Minute), MaxAttempts: 2, Kinds: []int{1}}
	writeSample := func(epoch string, observed time.Time) {
		t.Helper()
		value := fmt.Sprintf(`{"epoch":%q,"observed_at":%q,"retained_wal_bytes":0,"visible_temp_bytes":0,"wal_bytes_per_second":0,"hold":false}`,
			epoch, observed.UTC().Format(time.RFC3339Nano))
		if err := os.WriteFile(obs, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name       string
		epoch      string
		at         time.Time
		bytes      uint64
		failWrite  bool
		wantWrites int
	}{
		{"valid with an upper bound", "new", now, 110, false, 2},
		{"write error", "new", now, 110, true, 1},
		{"mount exhausted", "new", now, 100, false, 0},
		{"stale", "new", now.Add(-46 * time.Second), 110, false, 0},
		{"previous epoch", "old", now, 110, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeSample(tc.epoch, tc.at)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			w := bootstrapWindow{plan: plan, cancel: cancel, log: slog.Default(), floor: 100,
				available: func() (uint64, error) { return tc.bytes, nil }}
			writes := 0
			handle := w.wrap(func(context.Context, string, []byte) error {
				writes++
				if tc.failWrite {
					return fmt.Errorf("fixture write failure")
				}
				return nil
			})
			for range 3 {
				_ = handle(ctx, "wss://relay.invalid", []byte(`{"kind":1}`))
			}
			if ctx.Err() == nil || writes != tc.wantWrites {
				t.Fatalf("cancelled=%v writes=%d want %d", ctx.Err() != nil, writes, tc.wantWrites)
			}
		})
	}
}

func TestBootstrapPlanRejectsAdditionalCollectorsAndLargerLimits(t *testing.T) {
	now := time.Now()
	cfg := config.IngestorConfig{
		Runtime: config.IngestorRuntimeConfig{Mode: "live"},
		Relay: config.RelayConfig{URLs: []string{"wss://relay.invalid"},
			ActiveFilterGroup: "default_v1", FilterGroups: map[string]config.FilterGroup{"default_v1": {Kinds: []int{0, 1}}}},
		TrustGate: config.IngestorTrustGateConfig{Mode: "trusted_only"},
	}
	p := bootstrapPlan{Epoch: "new", Relay: cfg.Relay.URLs[0], StartsAt: now.Add(-time.Second),
		ExpiresAt: now.Add(time.Minute), Kinds: []int{0, 1}, MaxAttempts: 10000, MountPath: "/", MountID: "8:1",
		MaxDiskBytes: 1_000_000_000, MinAvailable: bootstrapReserve, Observation: "/bootstrap/sample.json", StateDirectory: "/bootstrap-state"}
	if err := p.validate(cfg, now); err != nil {
		t.Fatal(err)
	}
	cfg.ContactCrawl.Enabled = true
	if err := p.validate(cfg, now); err == nil {
		t.Fatal("bootstrap allowed contact list expansion")
	}
	cfg.ContactCrawl.Enabled = false
	p.MaxAttempts++
	if err := p.validate(cfg, now); err == nil {
		t.Fatal("bootstrap allowed more than 10000 attempts")
	}
	p.MaxAttempts--
	p.ExpiresAt = p.StartsAt.Add(15*time.Minute + time.Second)
	if err := p.validate(cfg, now); err == nil {
		t.Fatal("bootstrap allowed more than 15 minutes")
	}
}
