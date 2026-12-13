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
	"github.com/nostrmash/nostrmash/internal/ingestor/crawlbudget"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

const firstImportPermitMode = "first_import_v2"

type crawlPermitGrantKey struct{}
type crawlPermitGrant struct {
	process     string
	maxWALBytes int64
}

type crawlPilotFile struct {
	Mode                  string               `json:"mode"`
	Lease                 crawlbudget.Lease    `json:"lease"`
	Pressure              crawlbudget.Pressure `json:"pressure"`
	Relays                []string             `json:"relays"`
	MaxRequestsPerRelay   int64                `json:"max_requests_per_relay"`
	MaxWALBytesPerAttempt int64                `json:"max_wal_bytes_per_attempt"`
}

type crawlPilot struct {
	path, process  string
	lease          crawlbudget.Lease
	perRelayCap    int64
	maxWALBytes    int64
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
		if state.Mode != firstImportPermitMode {
			return nil, nil, fmt.Errorf("crawl pilot requires explicit first-import authorization")
		}
		approved := slices.Sorted(maps.Keys(normalizedRelaySet(cfg.RelayAllowlist, relayurl.NormalizeOptions{})))
		if len(approved) == 0 || !slices.Equal(state.Relays, approved) {
			return nil, nil, fmt.Errorf("crawl pilot permit differs from the effective relay allowlist")
		}
		if state.MaxRequestsPerRelay <= 0 || state.MaxRequestsPerRelay > state.Lease.Maximum.Requests {
			return nil, nil, fmt.Errorf("crawl pilot requires a per-relay request cap within the global grant")
		}
		if state.MaxWALBytesPerAttempt <= 0 || state.MaxWALBytesPerAttempt > math.MaxInt64/crawlMaxBatch ||
			state.MaxWALBytesPerAttempt > state.Lease.Maximum.WALBytes {
			return nil, nil, fmt.Errorf("crawl pilot requires a per-attempt WAL charge within the global grant")
		}
		if state.Lease.ExpiresAt.After(now.Add(time.Hour)) {
			return nil, nil, fmt.Errorf("crawl pilot cannot exceed one hour")
		}
		guard, err := crawlbudget.New(parent, p.process, state.Lease, now)
		if err != nil {
			return nil, nil, err
		}
		p.guard, p.lease, p.perRelayCap, p.approvedRelays, p.maxWALBytes = guard, state.Lease, state.MaxRequestsPerRelay, approved, state.MaxWALBytesPerAttempt
	} else if state.Mode != firstImportPermitMode || p.maxWALBytes != state.MaxWALBytesPerAttempt || p.lease != state.Lease || p.perRelayCap != state.MaxRequestsPerRelay || !slices.Equal(p.approvedRelays, state.Relays) {
		p.guard.Observe(crawlbudget.Pressure{}, now)
		return nil, nil, fmt.Errorf("crawl pilot lease cannot be replaced in an active process")
	}
	ctx, cancel, err := p.guard.Reserve(p.checkPressure(state, now), worstCrawlCycle(cfg, maxEdgeWritesPerAuthor, p.maxWALBytes), now)
	if err != nil {
		return nil, nil, err
	}
	return context.WithValue(ctx, crawlPermitGrantKey{}, crawlPermitGrant{process: p.process, maxWALBytes: p.maxWALBytes}), cancel, nil
}

func (p *crawlPilot) checkPressure(state crawlPilotFile, now time.Time) crawlbudget.Pressure {
	if state.Mode != firstImportPermitMode || p.maxWALBytes != state.MaxWALBytesPerAttempt || state.Lease != p.lease || p.perRelayCap != state.MaxRequestsPerRelay || !slices.Equal(p.approvedRelays, state.Relays) || state.Pressure.HealthyUntil.After(now.Add(2*time.Minute)) {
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
