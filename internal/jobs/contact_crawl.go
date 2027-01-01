package jobs

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

const (
	JobTypeContactCrawlImport  = "contact_crawl_first_import"
	contactCrawlSlot           = JobTypeContactCrawlImport + ":slot"
	ContactCrawlImportAttempts = 1
	// Use the bounded signed contact envelope. JSONB spacing in the queue
	// and predecessor proof is removed before re-validating this limit.
	ContactCrawlImportMaxBytes = nostr.ContactListWireBytes
	ContactCrawlImportDrain    = 15 * time.Second
	ContactCrawlMaxRetirements = 32
	ContactCrawlRetirementWAL  = 32 << 20
)

var (
	ErrContactCrawlImportOccupied = errors.New("first-import work is already outstanding")
	ErrContactCrawlImportHalted   = errors.New("contact crawl reservation failed under this pilot grant")
	ErrContactCrawlRetirementFull = errors.New("contact crawl retirement capacity unavailable")
	ErrContactCrawlRefreshGrant   = errors.New("contact crawl refresh requires a separate exact grant")
)

type ContactCrawlImportPayload struct {
	CriticalRecovery    bool                      `json:"critical_recovery,omitempty"`
	GraphEpoch          string                    `json:"graph_epoch,omitempty"`
	GraphMount          string                    `json:"graph_mount,omitempty"`
	GraphPG             string                    `json:"graph_pg,omitempty"`
	GraphTier           *int                      `json:"graph_tier,omitempty"`
	LifecycleGeneration uint64                    `json:"lifecycle_generation,omitempty"`
	LifecycleDigest     string                    `json:"lifecycle_digest,omitempty"`
	Event               json.RawMessage           `json:"event"`
	Relay               string                    `json:"relay"`
	ObservedAt          time.Time                 `json:"observed_at"`
	ValidUntil          time.Time                 `json:"valid_until"`
	Author              string                    `json:"author"`
	ClaimToken          string                    `json:"crawl_claim_token"`
	Cooldown            time.Duration             `json:"cooldown_ns"`
	PermitProcess       string                    `json:"permit_process"`
	MaxWALBytes         int64                     `json:"max_wal_bytes"`
	WALStartLSN         string                    `json:"wal_start_lsn"`
	Refresh             bool                      `json:"refresh,omitempty"`
	RetirementWALBytes  int64                     `json:"retirement_wal_bytes,omitempty"`
	RefreshGrant        *ContactCrawlRefreshGrant `json:"refresh_grant,omitempty"`
}

// ContactCrawlRefreshGrant is the separate, exact intent understood by the
// offline worker path. The first-import permit cannot supply this intent.
type ContactCrawlRefreshGrant struct {
	Process            string    `json:"process"`
	Author             string    `json:"author"`
	PredecessorEventID string    `json:"predecessor_event_id"`
	CandidateEventID   string    `json:"candidate_event_id"`
	ExpiresAt          time.Time `json:"expires_at"`
	MaxWALBytes        int64     `json:"max_wal_bytes"`
	RetirementWALBytes int64     `json:"retirement_wal_bytes"`
}

// CheckRefreshGrant verifies opt-in and exact event intent after loading the
// durable payload. The worker calls it with the verified signed event ID.
func (p ContactCrawlImportPayload) CheckRefreshGrant(candidateID string, now time.Time) error {
	if !p.Refresh {
		if p.RefreshGrant == nil && p.RetirementWALBytes == 0 {
			return nil
		}
		return ErrContactCrawlRefreshGrant
	}
	g := p.RefreshGrant
	if g == nil || !validCrawlPermitProcess(g.Process) || !contactlist.ValidPubkey(g.Author) ||
		!contactlist.ValidPubkey(g.PredecessorEventID) || !contactlist.ValidPubkey(g.CandidateEventID) ||
		g.Author != p.Author || g.Process != p.PermitProcess || g.CandidateEventID != candidateID ||
		g.MaxWALBytes <= 0 || g.MaxWALBytes != p.MaxWALBytes ||
		g.RetirementWALBytes != ContactCrawlRetirementWAL || g.RetirementWALBytes != p.RetirementWALBytes ||
		!g.ExpiresAt.After(now) || g.ExpiresAt.After(now.Add(ContactCrawlImportDrain)) ||
		p.ValidUntil.After(g.ExpiresAt) {
		return ErrContactCrawlRefreshGrant
	}
	return nil
}

// CheckContactCrawlRetirementCapacity serializes admission by scoped refreshes.
// A second READ COMMITTED statement sees the previous lock owner's updates.
// Ordinary graph writes and completed retirements do not acquire this lock.
func CheckContactCrawlRetirementCapacity(ctx context.Context, tx pgx.Tx) error {
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended('contact_crawl_retirement_capacity', 0))`).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return ErrContactCrawlRetirementFull
	}
	var outstanding int
	var held int64
	if err := tx.QueryRow(ctx, `
		SELECT count(*), coalesce(sum(crawl_retire_wal_bytes),0)::bigint FROM (
		   SELECT crawl_retire_wal_bytes FROM replaceable_event_purge
		   WHERE crawl_retire_wal_bytes IS NOT NULL
		   ORDER BY crawl_retire_reserved_at, event_id LIMIT $1
		) bounded
	`, ContactCrawlMaxRetirements).Scan(&outstanding, &held); err != nil {
		return err
	}
	if outstanding >= ContactCrawlMaxRetirements || held > (ContactCrawlMaxRetirements-1)*ContactCrawlRetirementWAL {
		return ErrContactCrawlRetirementFull
	}
	return nil
}

// EnqueueContactCrawlImport reserves the existing queue's unique admission
// slot. Using a fresh job ID for each lease prevents a recovered worker from
// completing a different attempt through the normal queue completion path.
func (q *Queue) EnqueueContactCrawlImport(ctx context.Context, payload ContactCrawlImportPayload) error {
	return q.EnqueueContactCrawlImportFenced(ctx, payload, nil)
}

func (q *Queue) EnqueueContactCrawlImportFenced(ctx context.Context, payload ContactCrawlImportPayload, fence func(context.Context, pgx.Tx) error) error {
	if payload.Refresh || payload.RefreshGrant != nil || payload.RetirementWALBytes != 0 {
		return ErrContactCrawlRefreshGrant
	}
	return q.enqueueContactCrawl(ctx, payload, fence)
}

// EnqueueContactCrawlRefresh binds a scoped permit to the same durable worker
// slot as a first import. The worker rechecks the signed candidate and predecessor.
func (q *Queue) EnqueueContactCrawlRefresh(ctx context.Context, payload ContactCrawlImportPayload, grant ContactCrawlRefreshGrant) error {
	return q.EnqueueContactCrawlRefreshFenced(ctx, payload, grant, nil)
}

func (q *Queue) EnqueueContactCrawlRefreshFenced(ctx context.Context, payload ContactCrawlImportPayload, grant ContactCrawlRefreshGrant, fence func(context.Context, pgx.Tx) error) error {
	if payload.Refresh || payload.RefreshGrant != nil || payload.RetirementWALBytes != 0 ||
		payload.PermitProcess != "" || payload.MaxWALBytes != 0 ||
		len(payload.Event) == 0 || len(payload.Event) > ContactCrawlImportMaxBytes {
		return ErrContactCrawlRefreshGrant
	}
	var candidate struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload.Event, &candidate); err != nil {
		return ErrContactCrawlRefreshGrant
	}
	payload.Refresh, payload.RefreshGrant = true, &grant
	payload.PermitProcess, payload.MaxWALBytes, payload.RetirementWALBytes = grant.Process, grant.MaxWALBytes, grant.RetirementWALBytes
	if err := payload.CheckRefreshGrant(candidate.ID, time.Now()); err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, payload.ValidUntil)
	defer cancel()
	return q.enqueueContactCrawl(ctx, payload, fence)
}

func (q *Queue) enqueueContactCrawl(ctx context.Context, payload ContactCrawlImportPayload, fence func(context.Context, pgx.Tx) error) error {
	if q == nil || q.pool == nil {
		return fmt.Errorf("contact crawl job queue is unavailable")
	}
	now := time.Now()
	if len(payload.Event) == 0 || len(payload.Event) > ContactCrawlImportMaxBytes ||
		!json.Valid(payload.Event) || strings.TrimSpace(payload.Relay) == "" ||
		payload.ObservedAt.IsZero() || payload.ValidUntil.After(payload.ObservedAt.Add(ContactCrawlImportDrain)) ||
		!payload.ValidUntil.After(now) || payload.ValidUntil.After(now.Add(ContactCrawlImportDrain)) ||
		payload.Author == "" || payload.ClaimToken == "" || payload.Cooldown <= 0 ||
		!validCrawlPermitProcess(payload.PermitProcess) || payload.MaxWALBytes <= 0 {
		return fmt.Errorf("contact crawl reservation has invalid input or deadline")
	}

	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	tx, err := q.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin first-import reservation: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '350ms'; SET LOCAL lock_timeout = '125ms'`); err != nil {
		return fmt.Errorf("set first-import reservation timeouts: %w", err)
	}
	if fence != nil {
		if err := fence(ctx, tx); err != nil {
			return err
		}
	}
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))`, contactCrawlSlot).Scan(&locked); err != nil {
		return fmt.Errorf("lock first-import slot: %w", err)
	}
	if !locked {
		return ErrContactCrawlImportOccupied
	}
	if payload.Refresh && payload.RefreshGrant.CandidateEventID != payload.RefreshGrant.PredecessorEventID {
		if err := CheckContactCrawlRetirementCapacity(ctx, tx); err != nil {
			return err
		}
	}
	if err := tx.QueryRow(ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&payload.WALStartLSN); err != nil {
		return fmt.Errorf("start first-import WAL reservation observation: %w", err)
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode first-import reservation: %w", err)
	}
	// Terminal jobs remain available to existing metrics and retention.
	// Release just their unique slot, without recycling a row or job ID.
	// Keep a settled refresh in that slot until its exact grant expires.
	if _, err := tx.Exec(ctx, `
		UPDATE jobs SET idempotency_key = NULL, payload = payload - 'event'
		WHERE idempotency_key = $1
		  AND COALESCE((payload->'refresh_grant'->>'expires_at')::timestamptz <= now(), true)
		  AND (
		    status = 'succeeded' OR
		    (status = 'dead' AND payload->>'permit_process' IS DISTINCT FROM $2)
		  )
	`, contactCrawlSlot, payload.PermitProcess); err != nil {
		return fmt.Errorf("release terminal first-import slot: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO jobs (job_type, worker_pool, payload, idempotency_key, max_attempts)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
	`, JobTypeContactCrawlImport, WorkerPoolBackfill, raw, contactCrawlSlot, ContactCrawlImportAttempts)
	if err != nil {
		return fmt.Errorf("reserve first-import slot: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrContactCrawlImportOccupied
	}
	notifyJobsAvailable(ctx, tx, WorkerPoolBackfill)
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit first-import reservation: %w", err)
	}
	return nil
}

func validCrawlPermitProcess(process string) bool {
	if len(process) != 32 {
		return false
	}
	_, err := hex.DecodeString(process)
	return err == nil
}

func HasOutstandingContactCrawlImportTx(ctx context.Context, tx pgx.Tx, token string) (bool, error) {
	var active bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM jobs WHERE idempotency_key=$1 AND status IN ('pending','running')
		AND payload->>'crawl_claim_token'=$2)`, contactCrawlSlot, token).Scan(&active)
	return active, err
}

// CheckContactCrawlImportSlot avoids network work while admission is busy or
// after a hard failure. A new process still needs its own valid pilot permit
// before it may retire a terminal failure from the previous grant.
func (q *Queue) CheckContactCrawlImportSlot(ctx context.Context, permitProcess string) error {
	if q == nil || q.pool == nil || !validCrawlPermitProcess(permitProcess) {
		return fmt.Errorf("contact crawl admission slot is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()
	var status, previousProcess string
	var refreshStillReserved bool
	err := q.pool.QueryRow(ctx, `
		SELECT status, COALESCE(payload->>'permit_process', ''),
		       COALESCE((payload->'refresh_grant'->>'expires_at')::timestamptz > now(), false)
		FROM jobs WHERE idempotency_key = $1
	`, contactCrawlSlot).Scan(&status, &previousProcess, &refreshStillReserved)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read outstanding first-import reservation: %w", err)
	}
	if status == "dead" && previousProcess == permitProcess {
		return ErrContactCrawlImportHalted
	}
	if !refreshStillReserved && (status == "succeeded" || status == "dead") {
		return nil
	}
	return ErrContactCrawlImportOccupied
}

// CheckContactCrawlRefreshCapacity screens out full or contended retirement
// capacity before using a relay request. Enqueue and the worker recheck capacity.
func (q *Queue) CheckContactCrawlRefreshCapacity(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()
	tx, err := q.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	return CheckContactCrawlRetirementCapacity(ctx, tx)
}

// LockContactCrawlImportTx fences canonical acceptance to the worker claim
// that supplied the reserved payload. Recovery reclaims the slot only after
// this transaction commits or aborts.
func LockContactCrawlImportTx(ctx context.Context, tx pgx.Tx, claim Job) error {
	var owned int64
	err := tx.QueryRow(ctx, `
		SELECT id FROM jobs
		WHERE id = $1 AND idempotency_key = $2 AND job_type = $3
		  AND status = 'running' AND locked_by = $4 AND locked_at = $5
		FOR UPDATE
	`, claim.ID, contactCrawlSlot, JobTypeContactCrawlImport, claim.LockedBy, claim.LockedAt).Scan(&owned)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrJobNotOwned
	}
	if err != nil {
		return fmt.Errorf("fence contact crawl reservation: %w", err)
	}
	return nil
}
