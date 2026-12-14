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
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/ingestor/crawlbudget"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

const (
	firstImportPermitMode = "first_import_v2"
	refreshPermitMode     = "bounded_refresh_v1"
)

type crawlPermitGrantKey struct{}
type crawlPermitGrant struct {
	process, author, candidate, predecessor string
	maxWALBytes, retirementWALBytes         int64
}

type crawlPilotFile struct {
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
	path, process  string
	grant          crawlPermitGrant
	mode           string
	lease          crawlbudget.Lease
	perRelayCap    int64
	approvedRelays []string
	guard          *crawlbudget.Guard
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
		if !state.validMode() {
			return nil, nil, fmt.Errorf("crawl pilot requires a valid first-import or separate refresh authorization")
		}
		approved := slices.Sorted(maps.Keys(normalizedRelaySet(cfg.RelayAllowlist, relayurl.NormalizeOptions{})))
		if len(approved) != 1 || !slices.Equal(state.Relays, approved) {
			return nil, nil, fmt.Errorf("crawl pilot permit differs from the effective relay allowlist")
		}
		if !contactlist.ValidPubkey(state.Author) || cfg.BatchSize != 1 || cfg.MaxRelaysPerPubkey != 1 || state.MaxRequestsPerRelay != 1 {
			return nil, nil, fmt.Errorf("crawl proof requires one explicit author and one relay request")
		}
		if state.MaxWALBytesPerAttempt <= 0 || state.MaxWALBytesPerAttempt > math.MaxInt64/crawlMaxBatch ||
			state.RetirementWALBytes > math.MaxInt64-state.MaxWALBytesPerAttempt {
			return nil, nil, fmt.Errorf("crawl pilot requires a per-attempt WAL charge within the global grant")
		}
		if state.Lease.Maximum != worstCrawlCycle(cfg, maxEdgeWritesPerAuthor, state.MaxWALBytesPerAttempt+state.RetirementWALBytes) {
			return nil, nil, fmt.Errorf("crawl proof requires an exact single-attempt reservation")
		}
		if state.Lease.ExpiresAt.After(now.Add(5 * time.Minute)) {
			return nil, nil, fmt.Errorf("crawl proof cannot exceed five minutes")
		}
		guard, err := crawlbudget.New(parent, p.process, state.Lease, now)
		if err != nil {
			return nil, nil, err
		}
		p.guard, p.lease, p.mode, p.grant = guard, state.Lease, state.Mode, state.authorization()
		p.perRelayCap, p.approvedRelays = state.MaxRequestsPerRelay, approved
	} else if !p.matches(state) {
		p.guard.Observe(crawlbudget.Pressure{}, now)
		return nil, nil, fmt.Errorf("crawl pilot lease cannot be replaced in an active process")
	}
	ctx, cancel, err := p.guard.Reserve(p.checkPressure(state, now), worstCrawlCycle(cfg, maxEdgeWritesPerAuthor, p.grant.maxWALBytes+p.grant.retirementWALBytes), now)
	if err != nil {
		return nil, nil, err
	}
	return context.WithValue(ctx, crawlPermitGrantKey{}, p.grant), cancel, nil
}

func (state crawlPilotFile) authorization() crawlPermitGrant {
	return crawlPermitGrant{process: state.Lease.Process, author: state.Author, candidate: state.CandidateEventID,
		predecessor: state.PredecessorEventID, maxWALBytes: state.MaxWALBytesPerAttempt, retirementWALBytes: state.RetirementWALBytes}
}

func (state crawlPilotFile) validMode() bool {
	switch state.Mode {
	case firstImportPermitMode:
		return state.CandidateEventID == "" && state.PredecessorEventID == "" && state.RetirementWALBytes == 0
	case refreshPermitMode:
		return contactlist.ValidPubkey(state.CandidateEventID) && contactlist.ValidPubkey(state.PredecessorEventID) &&
			state.CandidateEventID != state.PredecessorEventID && state.RetirementWALBytes > 0
	default:
		return false
	}
}

func (p *crawlPilot) matches(state crawlPilotFile) bool {
	return state.Mode == p.mode && state.authorization() == p.grant &&
		state.Lease == p.lease && state.MaxRequestsPerRelay == p.perRelayCap && slices.Equal(state.Relays, p.approvedRelays)
}

func (p *crawlPilot) checkPressure(state crawlPilotFile, now time.Time) crawlbudget.Pressure {
	if !p.matches(state) || state.Pressure.HealthyUntil.After(now.Add(45*time.Second)) {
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
			state, err := readCrawlPilot(p.path)
			now := time.Now()
			if err != nil {
				p.guard.Observe(crawlbudget.Pressure{}, now)
				return
			}
			p.guard.Observe(p.checkPressure(state, now), now)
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
