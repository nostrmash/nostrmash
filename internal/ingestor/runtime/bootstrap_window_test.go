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
	first, second := "10000000000000000000000000000000", "20000000000000000000000000000000"
	ticket := filepath.Join(t.TempDir(), "first.json")
	if err := os.WriteFile(ticket, []byte(`{"ticket_id":"`+first+`"}`), 0600); err != nil {
		t.Fatal(err)
	}
	var approved bootstrapPlan
	if _, err := readBootstrapJSON(ticket, &approved); err != nil {
		t.Fatal(err)
	}
	release, err := claimBootstrapPlan(dir, approved.TicketID)
	if err != nil {
		t.Fatal(err)
	}
	if newRelease, err := claimBootstrapPlan(dir, second); err == nil {
		newRelease()
		t.Fatal("concurrent plan claimed the same epoch directory")
	}
	release()
	renamed := filepath.Join(filepath.Dir(ticket), "another.json")
	if err := os.Rename(ticket, renamed); err != nil {
		t.Fatal(err)
	}
	var resumed bootstrapPlan
	if _, err := readBootstrapJSON(renamed, &resumed); err != nil {
		t.Fatal(err)
	}
	if newRelease, err := claimBootstrapPlan(dir, resumed.TicketID); err == nil {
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
	plan := bootstrapPlan{Epoch: "new", TicketID: "10000000000000000000000000000000", digest: "fixture-digest", PGSystemID: "1",
		Observation: obs, StartsAt: now.Add(-time.Minute), MaxAttempts: 2, Kinds: []int{1}, MaxWALBytes: 100, DrainWALBytes: 20}
	writeSample := func(epoch string, observed time.Time, digest string, cumulative uint64) {
		t.Helper()
		value := fmt.Sprintf(`{"epoch":%q,"ticket_id":%q,"ticket_sha256":%q,"postgres_system_id":"1","observed_at":%q,"retained_wal_bytes":0,"visible_temp_bytes":0,"wal_bytes_per_second":0,"cumulative_wal_bytes":%d,"hold":false}`,
			epoch, plan.TicketID, digest, observed.UTC().Format(time.RFC3339Nano), cumulative)
		if err := os.WriteFile(obs, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name       string
		epoch      string
		at         time.Time
		bytes      uint64
		digest     string
		cumulative uint64
		failWrite  bool
		wantWrites int
	}{
		{"valid with an upper bound", "new", now, 110, plan.digest, 0, false, 2},
		{"write error", "new", now, 110, plan.digest, 0, true, 1},
		{"mount exhausted", "new", now, 100, plan.digest, 0, false, 0},
		{"stale", "new", now.Add(-16 * time.Second), 110, plan.digest, 0, false, 0},
		{"previous epoch", "old", now, 110, plan.digest, 0, false, 0},
		{"other exact plan", "new", now, 110, "wrong", 0, false, 0},
		{"wal drain held", "new", now, 110, plan.digest, 80, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeSample(tc.epoch, tc.at, tc.digest, tc.cumulative)
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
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
	p := bootstrapPlan{Epoch: "new", TicketID: "10000000000000000000000000000000", PGSystemID: "1",
		WALBaseline: 1, MaxWALBytes: 100, DrainWALBytes: 10, DrainDiskBytes: 100,
		MinAccepted: 1, MinAcceptedPercent: 10, Relay: cfg.Relay.URLs[0], StartsAt: now.Add(-time.Second),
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

func TestBootstrapOutcomeRequiresAdmissionAndSeparatesNormalCheckpoint(t *testing.T) {
	w := bootstrapWindow{log: slog.Default(), attempts: 100, plan: bootstrapPlan{
		Epoch: "new", Relay: "wss://relay.invalid", Kinds: []int{0, 1}, MinAccepted: 1, MinAcceptedPercent: 10,
	}}
	if err := w.result(errBootstrapAttemptsDone, 1, 0); err == nil {
		t.Fatal("nearly empty canonical intake was reported as success")
	}
	if err := w.result(errBootstrapAttemptsDone, 10, 0); err != nil {
		t.Fatal(err)
	}
	if err := w.result(fmt.Errorf("timed-out write: %w", context.DeadlineExceeded), 10, 0); err == nil {
		t.Fatal("a timed-out write cannot look like the ticket reaching its deadline")
	}
	next := w.plan
	next.TicketID = "another-ticket"
	if next.checkpointGroup() != w.plan.checkpointGroup() {
		t.Fatal("compatible tickets must share bounded checkpoint progress")
	}
	next.Kinds = []int{0, 1, 5}
	if next.checkpointGroup() == w.plan.checkpointGroup() {
		t.Fatal("a changed filter must not inherit checkpoint progress")
	}
}
