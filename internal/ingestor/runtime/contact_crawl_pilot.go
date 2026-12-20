package runtime

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/ingestor/crawlbudget"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

const (
	firstImportPermitMode         = "first_import_v2"
	adaptiveFirstImportPermitMode = "first_import_adaptive_v1"
	refreshPermitMode             = "bounded_refresh_v1"
	maxCrawlPermitWindow          = 5 * time.Minute
)

type crawlPermitGrantKey struct{}
type crawlPermitGrant struct {
	receipt                                 *crawlReceipt
	process, author, candidate, predecessor string
	maxWALBytes, retirementWALBytes         int64
	adaptive                                bool
	charge                                  func() error
}

type crawlPilotFile struct {
	SingleUse             bool                 `json:"single_use,omitempty"`
	CandidateEventID      string               `json:"candidate_event_id,omitempty"`
	PredecessorEventID    string               `json:"predecessor_event_id,omitempty"`
	RetirementWALBytes    int64                `json:"retirement_wal_bytes,omitempty"`
	Author                string               `json:"author"`
	Mode                  string               `json:"mode"`
	Lease                 crawlbudget.Lease    `json:"lease"`
	Pressure              crawlbudget.Pressure `json:"pressure"`
	Relays                []string             `json:"relays"`
	MaxRequestsPerRelay   int64                `json:"max_requests_per_relay"`
	MaxWALBytesPerAttempt int64                `json:"max_wal_bytes_per_attempt"`
}

type crawlPilot struct {
	singleUse          bool
	continuousPressure func(time.Time) error
	mu                 sync.Mutex
	path, process      string
	grant              crawlPilotScope
	mode               string
	lease              crawlbudget.Lease
	perRelayCap        int64
	approvedRelays     []string
	guard              *crawlbudget.Guard
}

type crawlPilotScope struct {
	process, author, candidate, predecessor string
	maxWALBytes, retirementWALBytes         int64
}

func newCrawlPilot(path string, log *slog.Logger, entropy io.Reader) (*crawlPilot, error) {
	if path == "" {
		return nil, fmt.Errorf("crawl pilot requires a permit file")
	}
	var id [16]byte
	if _, err := io.ReadFull(entropy, id[:]); err != nil {
		return nil, fmt.Errorf("generate crawl pilot process identity: %w", err)
	}
	process := hex.EncodeToString(id[:])
	log.Info("contact_list_crawl_waiting_for_pilot_lease", "process", process)
	return &crawlPilot{path: path, process: process}, nil
}

func readCrawlPilot(path string) (crawlPilotFile, error) {
	const limit = 4096
	initial, err := os.Lstat(path)
	if err != nil {
		return crawlPilotFile{}, err
	}
	if !initial.Mode().IsRegular() || initial.Size() > limit {
		return crawlPilotFile{}, fmt.Errorf("crawl pilot expects a regular file of at most %d bytes", limit)
	}
	file, err := os.Open(path)
	if err != nil {
		return crawlPilotFile{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return crawlPilotFile{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return crawlPilotFile{}, fmt.Errorf("crawl pilot expects a regular file of at most %d bytes", limit)
	}
	decoder := json.NewDecoder(io.LimitReader(file, limit+1))
	decoder.DisallowUnknownFields()
	var state crawlPilotFile
	if err := decoder.Decode(&state); err != nil {
		return crawlPilotFile{}, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return crawlPilotFile{}, fmt.Errorf("unexpected trailing data in crawl pilot file")
	}
	return state, nil
}

func (p *crawlPilot) reserve(parent context.Context, cfg config.IngestorContactCrawlConfig, maxEdgeWritesPerAuthor int64) (context.Context, context.CancelFunc, error) {
	return p.reserveAfterSlotCheck(parent, cfg, maxEdgeWritesPerAuthor, nil)
}

func (p *crawlPilot) reserveAfterSlotCheck(parent context.Context, cfg config.IngestorContactCrawlConfig, maxEdgeWritesPerAuthor int64,
	checkSlot func(context.Context, crawlPermitGrant) error) (context.Context, context.CancelFunc, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	state, err := readCrawlPilot(p.path)
	now := time.Now()
	if err != nil {
		if p.guard != nil {
			p.guard.Observe(crawlbudget.Pressure{}, now)
		}
		return nil, nil, err
	}
	if maxEdgeWritesPerAuthor <= 0 || maxEdgeWritesPerAuthor > math.MaxInt64/crawlMaxBatch {
		return nil, nil, fmt.Errorf("crawl pilot requires a bound on accepted edge writes")
	}
	if p.guard == nil {
		if !state.validMode() || (state.SingleUse && state.Mode == adaptiveFirstImportPermitMode) {
			return nil, nil, fmt.Errorf("crawl pilot requires a valid first-import or separate refresh authorization")
		}
		approved := slices.Sorted(maps.Keys(normalizedRelaySet(cfg.RelayAllowlist, relayurl.NormalizeOptions{})))
		if len(approved) == 0 || !slices.Equal(state.Relays, approved) {
			return nil, nil, fmt.Errorf("crawl pilot permit differs from the effective relay allowlist")
		}
		if cfg.BatchSize != 1 || cfg.MaxRelaysPerPubkey <= 0 || state.MaxRequestsPerRelay <= 0 || state.MaxRequestsPerRelay > state.Lease.Maximum.Requests {
			return nil, nil, fmt.Errorf("crawl first import requires one author slot and bounded relay requests")
		}
		if state.MaxWALBytesPerAttempt <= 0 || state.MaxWALBytesPerAttempt > math.MaxInt64/crawlMaxBatch ||
			state.RetirementWALBytes > math.MaxInt64-state.MaxWALBytesPerAttempt {
			return nil, nil, fmt.Errorf("crawl pilot requires a per-attempt WAL charge within the global grant")
		}
		if state.Mode != adaptiveFirstImportPermitMode {
			if !contactlist.ValidPubkey(state.Author) || len(approved) != 1 || cfg.MaxRelaysPerPubkey != 1 || state.MaxRequestsPerRelay != 1 {
				return nil, nil, fmt.Errorf("crawl proof requires one explicit author and one relay request")
			}
			if state.Lease.Maximum != worstCrawlCycle(cfg, maxEdgeWritesPerAuthor, state.MaxWALBytesPerAttempt+state.RetirementWALBytes) || state.Lease.ExpiresAt.After(now.Add(maxCrawlPermitWindow)) {
				return nil, nil, fmt.Errorf("crawl proof requires an exact single-attempt reservation within five minutes")
			}
		} else if state.Author != "" {
			return nil, nil, fmt.Errorf("adaptive first import uses the oldest due eligible author")
		} else if state.Lease.ExpiresAt.After(now.Add(maxCrawlPermitWindow)) {
			return nil, nil, fmt.Errorf("adaptive first import requires a renewable permit within five minutes")
		}
		// Retire an expired single-use nonce even if no work started.
		p.singleUse = state.SingleUse && state.Lease.Process == p.process
		guard, err := crawlbudget.New(parent, p.process, state.Lease, now)
		if err != nil {
			return nil, nil, err
		}
		p.singleUse = state.SingleUse
		p.guard, p.lease, p.mode, p.grant = guard, state.Lease, state.Mode, state.authorization()
		p.perRelayCap, p.approvedRelays = state.MaxRequestsPerRelay, approved
	} else if !p.matches(state) {
		p.guard.Observe(crawlbudget.Pressure{}, now)
		return nil, nil, fmt.Errorf("crawl pilot renewal changed the active scope or resource commitment")
	}
	pressure := p.checkPressure(state, now)
	if p.mode == adaptiveFirstImportPermitMode {
		p.guard.Renew(state.Lease, pressure, now)
	}
	maximum := worstCrawlCycle(cfg, maxEdgeWritesPerAuthor, p.grant.maxWALBytes+p.grant.retirementWALBytes)
	grant := crawlPermitGrant{
		process: p.grant.process, author: p.grant.author, candidate: p.grant.candidate, predecessor: p.grant.predecessor,
		maxWALBytes: p.grant.maxWALBytes, retirementWALBytes: p.grant.retirementWALBytes,
		adaptive: p.mode == adaptiveFirstImportPermitMode,
	}
	if checkSlot != nil {
		checkCtx, done, err := p.guard.Check(pressure, maximum, now)
		if err != nil {
			return nil, nil, err
		}
		if err := checkSlot(checkCtx, grant); err != nil {
			done()
			return nil, nil, err
		}
		grant.charge = sync.OnceValue(func() error {
			if err := checkCtx.Err(); err != nil {
				return err
			}
			p.mu.Lock()
			defer p.mu.Unlock()
			now := time.Now()
			current, err := readCrawlPilot(p.path)
			if err != nil {
				p.guard.Observe(crawlbudget.Pressure{}, now)
				return err
			}
			_, cancel, err := p.guard.Reserve(p.checkPressure(current, now), maximum, now)
			if cancel != nil {
				cancel()
			}
			return err
		})
		return context.WithValue(checkCtx, crawlPermitGrantKey{}, grant), done, nil
	}
	ctx, cancel, err := p.guard.Reserve(pressure, maximum, time.Now())
	if err != nil {
		return nil, nil, err
	}
	return context.WithValue(ctx, crawlPermitGrantKey{}, grant), cancel, nil
}

func (p *crawlPilot) matches(state crawlPilotFile) bool {
	lease := state.Lease
	if p.mode == adaptiveFirstImportPermitMode {
		lease.ExpiresAt = p.lease.ExpiresAt
	}
	return state.SingleUse == p.singleUse && state.Mode == p.mode && state.authorization() == p.grant &&
		lease == p.lease && state.MaxRequestsPerRelay == p.perRelayCap && slices.Equal(state.Relays, p.approvedRelays)
}

func (state crawlPilotFile) authorization() crawlPilotScope {
	return crawlPilotScope{process: state.Lease.Process, author: state.Author, candidate: state.CandidateEventID,
		predecessor: state.PredecessorEventID, maxWALBytes: state.MaxWALBytesPerAttempt, retirementWALBytes: state.RetirementWALBytes}
}

func (state crawlPilotFile) validMode() bool {
	switch state.Mode {
	case firstImportPermitMode, adaptiveFirstImportPermitMode:
		return state.CandidateEventID == "" && state.PredecessorEventID == "" && state.RetirementWALBytes == 0
	case refreshPermitMode:
		return contactlist.ValidPubkey(state.CandidateEventID) && contactlist.ValidPubkey(state.PredecessorEventID) &&
			state.CandidateEventID != state.PredecessorEventID && state.RetirementWALBytes > 0
	default:
		return false
	}
}

func (p *crawlPilot) checkPressure(state crawlPilotFile, now time.Time) crawlbudget.Pressure {
	if p.continuousPressure != nil && p.continuousPressure(now) != nil {
		return crawlbudget.Pressure{}
	}
	if !p.matches(state) || state.Pressure.HealthyUntil.After(now.Add(45*time.Second)) ||
		state.Lease.ExpiresAt.After(now.Add(maxCrawlPermitWindow)) ||
		(state.Pressure.Suspended && p.mode != adaptiveFirstImportPermitMode) {
		return crawlbudget.Pressure{}
	}
	return state.Pressure
}

func (p *crawlPilot) monitor(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.guard.Done():
			return
		case <-ticker.C:
			p.mu.Lock()
			state, err := readCrawlPilot(p.path)
			now := time.Now()
			if err != nil {
				p.guard.Observe(crawlbudget.Pressure{}, now)
				p.mu.Unlock()
				return
			}
			if p.mode == adaptiveFirstImportPermitMode {
				p.guard.Renew(state.Lease, p.checkPressure(state, now), now)
			} else {
				p.guard.Observe(p.checkPressure(state, now), now)
			}
			p.mu.Unlock()
		}
	}
}

// Reserve one request per author and route even if author filters are grouped.
// Socket limits include frames, control traffic, TLS and the HTTP upgrade.
func worstCrawlCycle(cfg config.IngestorContactCrawlConfig, maxEdgeWritesPerAuthor, walBytesPerAttempt int64) crawlbudget.Resources {
	authors := int64(min(crawlMaxBatch, cfg.BatchSize))
	requests := authors * int64(min(cfg.MaxRelaysPerPubkey, crawlMaxRoutes))
	return crawlbudget.Resources{
		Authors: authors, Requests: requests,
		Bytes:               requests * (crawlWireReadBytes + crawlWireWriteBytes),
		Edges:               authors * maxEdgeWritesPerAuthor,
		FirstImportAttempts: authors * jobs.ContactCrawlImportAttempts,
		WALBytes:            authors * walBytesPerAttempt * jobs.ContactCrawlImportAttempts,
	}
}
