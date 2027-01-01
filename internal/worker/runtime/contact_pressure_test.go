package runtime

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/jobs"
)

func TestWorkerGraphAuthority(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	yes, no, tier := true, false, 1
	lease := contactlist.Lease{Epoch: "A", MountID: "1:2", PGSystemID: "34", ObservedAt: now, Allow: &yes}
	g := contactlist.GraphPressure{Lease: lease, Generation: 1, Digest: strings.Repeat("a", 64), Tier: &tier, Maintenance: &no, Mutate: true}
	payload := jobs.ContactCrawlImportPayload{LifecycleGeneration: 1, LifecycleDigest: g.Digest, ValidUntil: now.Add(15 * time.Second), GraphTier: &tier, GraphEpoch: lease.Epoch, GraphMount: lease.MountID, GraphPG: lease.PGSystemID}
	publish := func(file string, value any) {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, file), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	publish("admission.json", lease)
	check := func(expected bool) {
		t.Helper()
		publish("graph.json", g)
		if workerGraphAllowed(dir, payload, now) != expected {
			t.Fatalf("expected authority %v", expected)
		}
	}
	check(true)
	g.Recovery = true
	check(false)
	payload.CriticalRecovery = true
	check(false)
	tier = 0
	check(true)
	g.Recovery = false
	check(false)
	tier = 1
	payload.CriticalRecovery = false
	for _, field := range []*string{&payload.GraphEpoch, &payload.GraphMount, &payload.GraphPG} {
		original := *field
		*field = "another"
		check(false)
		*field = original
	}
	g.Mutate = false
	check(false)
	g.Mutate = true
	g.Maintenance = &yes
	check(false)
	payload.Refresh = true
	check(true)
	g.ObservedAt = now.Add(-15 * time.Second)
	check(false)
	g.Lease = lease
	check(true)
	lease.Allow = &no
	publish("admission.json", lease)
	check(false)
}
