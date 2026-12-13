package runtime

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/ingestor/crawlbudget"
)

func TestCrawlPilotHoldsOnUnhealthyFileAndDoesNotResume(t *testing.T) {
	now := time.Now()
	cfg := config.IngestorContactCrawlConfig{BatchSize: 1, MaxRelaysPerPubkey: 1}
	pilot := &crawlPilot{path: filepath.Join(t.TempDir(), "lease.json"), process: "test"}
	state := crawlPilotFile{
		MaxRequestsPerRelay: 1,
		Lease:               crawlbudget.Lease{Process: "test", ExpiresAt: now.Add(30 * time.Minute), Maximum: worstCrawlCycle(cfg)},
		Pressure:            crawlbudget.Pressure{Safe: true, HealthyUntil: now.Add(time.Minute)},
	}
	write := func() {
		t.Helper()
		data, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(pilot.path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write()
	ctx, cancel, err := pilot.reserve(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	state.Pressure.Safe = false
	write()
	if _, _, err := pilot.reserve(t.Context(), cfg); !errors.Is(err, crawlbudget.ErrStopped) || ctx.Err() == nil {
		t.Fatalf("unhealthy pilot did not stop in-flight work: err=%v ctx=%v", err, ctx.Err())
	}
	state.Pressure.Safe = true
	write()
	if _, _, err := pilot.reserve(t.Context(), cfg); !errors.Is(err, crawlbudget.ErrStopped) {
		t.Fatalf("a new heartbeat resumed a stopped lease: %v", err)
	}
	restarted := &crawlPilot{path: pilot.path, process: "new-process"}
	if _, _, err := restarted.reserve(t.Context(), cfg); !errors.Is(err, crawlbudget.ErrStopped) {
		t.Fatalf("old file authorized a restart: %v", err)
	}
}
