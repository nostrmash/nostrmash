package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/ingestor/crawlbudget"
	"github.com/nostrmash/nostrmash/internal/store"
)

func TestCrawlPilotHoldsOnUnhealthyFileAndDoesNotResume(t *testing.T) {
	now := time.Now()
	cfg := config.IngestorContactCrawlConfig{BatchSize: 1, MaxRelaysPerPubkey: 1, RelayAllowlist: []string{"wss://approved.example"}}
	pilot := &crawlPilot{path: filepath.Join(t.TempDir(), "lease.json"), process: "test"}
	state := crawlPilotFile{
		Author:                strings.Repeat("a", 64),
		Mode:                  firstImportPermitMode,
		MaxWALBytesPerAttempt: 1 << 20,
		MaxRequestsPerRelay:   1,
		Relays:                []string{"wss://approved.example"},
		Lease:                 crawlbudget.Lease{Process: "test", ExpiresAt: now.Add(2 * time.Minute), Maximum: worstCrawlCycle(cfg, 20, 1<<20)},
		Pressure:              crawlbudget.Pressure{Safe: true, HealthyUntil: now.Add(30 * time.Second)},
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
	valid := state.Lease.Maximum
	state.Lease.Maximum.Requests++
	write()
	if _, _, err := pilot.reserve(t.Context(), cfg, 20); err == nil {
		t.Fatal("an oversized permit authorized work")
	}
	state.Lease.Maximum = valid
	state.Author = ""
	write()
	if _, _, err := pilot.reserve(t.Context(), cfg, 20); err == nil {
		t.Fatal("a permit without an author authorized work")
	}
	state.Author = strings.Repeat("a", 64)
	state.Relays[0] = "wss://unapproved.example"
	write()
	if _, _, err := pilot.reserve(t.Context(), cfg, 20); err == nil {
		t.Fatal("a permit for a different relay authorized work")
	}
	state.Relays[0] = "wss://approved.example"
	write()
	ctx, cancel, err := pilot.reserve(t.Context(), cfg, 20)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	grant, ok := ctx.Value(crawlPermitGrantKey{}).(crawlPermitGrant)
	if !ok || grant.author != state.Author {
		t.Fatalf("granted author = %q", grant.author)
	}
	state.Author = strings.Repeat("b", 64)
	if pilot.checkPressure(state, now).Safe {
		t.Fatal("different author renewed matching pressure")
	}
	state.Author = grant.author
	state.Pressure.Safe = false
	write()
	if _, _, err := pilot.reserve(t.Context(), cfg, 20); !errors.Is(err, crawlbudget.ErrStopped) || ctx.Err() == nil {
		t.Fatalf("unhealthy pilot did not stop in-flight work: err=%v ctx=%v", err, ctx.Err())
	}
	state.Pressure.Safe = true
	write()
	if _, _, err := pilot.reserve(t.Context(), cfg, 20); !errors.Is(err, crawlbudget.ErrStopped) {
		t.Fatalf("a new heartbeat resumed a stopped lease: %v", err)
	}
	restarted := &crawlPilot{path: pilot.path, process: "new-process"}
	if _, _, err := restarted.reserve(t.Context(), cfg, 20); !errors.Is(err, crawlbudget.ErrStopped) {
		t.Fatalf("old file authorized a restart: %v", err)
	}
}

func TestCrawlPilotRequiresSecureProcessIdentity(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	if pilot, err := newCrawlPilot("", log, strings.NewReader("")); pilot != nil || err == nil {
		t.Fatalf("missing permit path created a pilot: %v, %v", pilot, err)
	}
	if pilot, err := newCrawlPilot("permit.json", log, strings.NewReader("short")); pilot != nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short entropy read created a pilot: %v, %v", pilot, err)
	}
}

func TestAdaptiveCrawlPermitConsumesItsFiniteGrantAndStopsOnPressure(t *testing.T) {
	now := time.Now()
	cfg := config.IngestorContactCrawlConfig{BatchSize: 1, MaxRelaysPerPubkey: 1, RelayAllowlist: []string{"wss://approved.example"}}
	pilot := &crawlPilot{path: filepath.Join(t.TempDir(), "lease.json"), process: "adaptive"}
	state := crawlPilotFile{Mode: adaptiveFirstImportPermitMode, MaxRequestsPerRelay: 2, MaxWALBytesPerAttempt: 1 << 20,
		Relays: cfg.RelayAllowlist, Pressure: crawlbudget.Pressure{Safe: true, HealthyUntil: now.Add(30 * time.Second)},
		Lease: crawlbudget.Lease{Process: pilot.process, ExpiresAt: now.Add(time.Minute), Maximum: crawlbudget.Resources{
			Authors: 2, Requests: 2, Bytes: 2 * (crawlWireReadBytes + crawlWireWriteBytes), Edges: 40, FirstImportAttempts: 2, WALBytes: 2 << 20,
		}},
	}
	write := func() {
		t.Helper()
		raw, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(pilot.path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write()
	if _, _, err := pilot.reserveAfterSlotCheck(t.Context(), cfg, 20, func(context.Context, crawlPermitGrant) error {
		return errors.New("occupied slot")
	}); err == nil {
		t.Fatal("an occupied slot reached dispatch")
	}
	for i := 0; i < 3; i++ {
		ctx, cancel, err := pilot.reserveAfterSlotCheck(t.Context(), cfg, 20, func(context.Context, crawlPermitGrant) error { return nil })
		if err != nil || ctx.Err() != nil {
			t.Fatalf("empty candidate check exhausted the budget: %v", err)
		}
		cancel()
	}
	for i := 0; i < 2; i++ {
		ctx, cancel, err := pilot.reserve(t.Context(), cfg, 20)
		if err != nil {
			t.Fatal(err)
		}
		grant, ok := ctx.Value(crawlPermitGrantKey{}).(crawlPermitGrant)
		if !ok || !grant.adaptive || grant.author != "" {
			t.Fatalf("unexpected authority: %+v", grant)
		}
		cancel()
		if i == 0 {
			state.Lease.ExpiresAt = now.Add(2 * time.Minute)
			write()
		}
	}
	if _, _, err := pilot.reserve(t.Context(), cfg, 20); !errors.Is(err, crawlbudget.ErrStopped) {
		t.Fatalf("exhausted grant authorized another cycle: %v", err)
	}
	// A fresh permit cannot transfer authorizations across a process restart.
	other := &crawlPilot{path: pilot.path, process: "different"}
	if _, _, err := other.reserve(t.Context(), cfg, 20); !errors.Is(err, crawlbudget.ErrStopped) {
		t.Fatalf("stale permit authorized restart: %v", err)
	}
}

type noWorkCrawlStore struct {
	contactListCrawlStore
}

type noRequestsCrawlFetcher struct {
	crawlPageFetcher
}

func TestCrawlLoopRequiresPermitAndExplicitRelayAllowlist(t *testing.T) {
	for name, cfg := range map[string]config.IngestorContactCrawlConfig{
		"missing permit path":     {Enabled: true, RelayAllowlist: []string{"wss://approved.example"}},
		"missing permit file":     {Enabled: true, PilotFile: filepath.Join(t.TempDir(), "missing"), RelayAllowlist: []string{"wss://approved.example"}},
		"missing crawl allowlist": {Enabled: true, PilotFile: filepath.Join(t.TempDir(), "permit")},
	} {
		t.Run(name, func(t *testing.T) {
			runContactListCrawlLoop(t.Context(), slog.New(slog.DiscardHandler), noWorkCrawlStore{}, cfg,
				[]string{"wss://implicit.example"}, []string{"wss://implicit.example"}, nil, true, noRequestsCrawlFetcher{},
				&crawlRecoveryAdmission{maxEdgeWritesPerAuthor: 20, checkSlot: func(context.Context, crawlPermitGrant) error { return nil }, handle: func(context.Context, store.ContactListCrawlEntry, crawlCandidate, time.Duration) error {
					t.Fatal("an unapproved pilot dispatched event ingestion")
					return nil
				}})
		})
	}
}

func TestCrawlLoopDoesNotUseUnbudgetedCanonicalIngestion(t *testing.T) {
	cfg := config.IngestorContactCrawlConfig{
		Enabled: true, PilotFile: filepath.Join(t.TempDir(), "permit"), RelayAllowlist: []string{"wss://approved.example"},
	}
	// A missing admission handler must never fall back to ordinary ingest.
	runContactListCrawlLoop(t.Context(), slog.New(slog.DiscardHandler), noWorkCrawlStore{}, cfg,
		[]string{"wss://approved.example"}, nil, nil, true, noRequestsCrawlFetcher{}, nil)
}

func TestCrawlPilotRejectsMalformedPermitFiles(t *testing.T) {
	for name, payload := range map[string]string{
		"incomplete": "{",
		"unknown":    `{"unexpected": true}`,
		"trailing":   "{} {}",
		"oversized":  strings.Repeat(" ", 4097),
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "permit.json")
			if err := os.WriteFile(path, []byte(payload), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := readCrawlPilot(path); err == nil {
				t.Fatal("invalid permit file was read")
			}
		})
	}
}

func TestCrawlRefreshPermitUsesExactIdentityAndTwoWALReservations(t *testing.T) {
	now := time.Now()
	cfg := config.IngestorContactCrawlConfig{BatchSize: 1, MaxRelaysPerPubkey: 1, RelayAllowlist: []string{"wss://approved.example"}}
	const writeWAL = 1 << 20
	const retirementWAL = 2 << 20
	pilot := &crawlPilot{path: filepath.Join(t.TempDir(), "permit.json"), process: "test"}
	state := crawlPilotFile{
		Mode: refreshPermitMode, Author: strings.Repeat("a", 64),
		CandidateEventID: strings.Repeat("b", 64), PredecessorEventID: strings.Repeat("c", 64),
		MaxWALBytesPerAttempt: writeWAL, RetirementWALBytes: retirementWAL,
		MaxRequestsPerRelay: 1, Relays: cfg.RelayAllowlist,
		Lease:    crawlbudget.Lease{Process: "test", ExpiresAt: now.Add(time.Minute), Maximum: worstCrawlCycle(cfg, 64, writeWAL+retirementWAL)},
		Pressure: crawlbudget.Pressure{Safe: true, HealthyUntil: now.Add(30 * time.Second)},
	}
	write := func(permit crawlPilotFile) {
		t.Helper()
		data, err := json.Marshal(permit)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(pilot.path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	invalid := state
	invalid.Lease.Maximum.WALBytes = writeWAL
	write(invalid)
	if _, _, err := pilot.reserve(t.Context(), cfg, 64); err == nil {
		t.Fatal("refresh accepted without retirement reserve")
	}
	invalid = state
	invalid.Mode = firstImportPermitMode
	write(invalid)
	if _, _, err := pilot.reserve(t.Context(), cfg, 64); err == nil {
		t.Fatal("first import accepted refresh identities")
	}
	write(state)
	ctx, cancel, err := pilot.reserve(t.Context(), cfg, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	if grant, ok := ctx.Value(crawlPermitGrantKey{}).(crawlPermitGrant); !ok || grant.author != state.Author ||
		grant.candidate != state.CandidateEventID || grant.predecessor != state.PredecessorEventID ||
		grant.maxWALBytes != writeWAL || grant.retirementWALBytes != retirementWAL {
		t.Fatalf("refresh permit did not pin the two event IDs and budgets: %+v", grant)
	}
	state.PredecessorEventID = strings.Repeat("d", 64)
	if pilot.checkPressure(state, now).Safe {
		t.Fatal("different predecessor extended the pressure heartbeat")
	}
}

func TestCrawlSingleUseRotatesBetweenLanesWithoutRestart(t *testing.T) {
	dir := t.TempDir()
	ready := filepath.Join(dir, "status")
	cfg := config.IngestorContactCrawlConfig{Enabled: true, Interval: 10 * time.Millisecond, PilotFile: filepath.Join(dir, "permit"), BatchSize: 1, MaxRelaysPerPubkey: 1, RelayAllowlist: []string{"wss://approved.example"}, RetryDelay: time.Minute, RefetchInterval: time.Hour}
	author := strings.Repeat("a", 64)
	st := &fakeContactCrawlStore{claimed: []store.ContactListCrawlEntry{{Pubkey: author}}, state: "missing"}
	var calls atomic.Int32
	fetch := fakeCrawlFetcher(func(context.Context, string, []backfill.PageRequest, backfill.PageLimits) (backfill.PageResult, error) {
		calls.Add(1)
		return backfill.PageResult{EOSESeen: true, BytesRead: 42}, nil
	})
	ctx, stop := context.WithTimeout(t.Context(), 4*time.Second)
	done := make(chan struct{})
	defer func() { stop(); <-done }()
	go func() {
		defer close(done)
		runContactListCrawlLoop(ctx, nil, st, cfg, cfg.RelayAllowlist, nil, nil, true, fetch, &crawlRecoveryAdmission{
			statusPath: ready, maxEdgeWritesPerAuthor: 64, checkSlot: func(context.Context, crawlPermitGrant) error { return nil },
			handle: func(context.Context, store.ContactListCrawlEntry, crawlCandidate, time.Duration) error {
				return errors.New("unexpected admission")
			},
		})
	}()
	read := func(previous string) crawlStatus {
		t.Helper()
		for ctx.Err() == nil {
			var r crawlStatus
			raw, err := os.ReadFile(ready)
			if err == nil && json.Unmarshal(raw, &r) == nil && r.Ready != "" && r.Ready != previous {
				return r
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("no fresh opportunity")
		return crawlStatus{}
	}
	status := read("")
	for i, mode := range []string{firstImportPermitMode, refreshPermitMode, firstImportPermitMode} {
		now := time.Now()
		state := crawlPilotFile{Mode: mode, SingleUse: true, Author: author, Relays: cfg.RelayAllowlist, MaxRequestsPerRelay: 1, MaxWALBytesPerAttempt: 512 << 20, Pressure: crawlbudget.Pressure{Safe: true, HealthyUntil: now.Add(10 * time.Second)}}
		if mode == refreshPermitMode {
			state.RetirementWALBytes = 32 << 20
			state.CandidateEventID = strings.Repeat("b", 64)
			state.PredecessorEventID = strings.Repeat("c", 64)
		}
		state.Lease = crawlbudget.Lease{Process: status.Ready, ExpiresAt: now.Add(40 * time.Second), Maximum: worstCrawlCycle(cfg, 64, state.MaxWALBytesPerAttempt+state.RetirementWALBytes)}
		if i == 2 {
			state.Lease.ExpiresAt = now.Add(-time.Second)
		}
		raw, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfg.PilotFile, raw, 0600); err != nil {
			t.Fatal(err)
		}
		status = read(status.Ready)
		want := int64(1)
		if i == 2 {
			want = 0
		}
		if status.Last.Process != state.Lease.Process || status.Last.Requests != want {
			t.Fatalf("bad receipt %+v", status)
		}
		time.Sleep(30 * time.Millisecond)
	}
	if calls.Load() != 2 {
		t.Fatalf("replayed or expired permit dispatched: %d", calls.Load())
	}
}
