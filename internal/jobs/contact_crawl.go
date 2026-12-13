package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	JobTypeContactCrawlImport  = "contact_crawl_first_import"
	contactCrawlSlot           = JobTypeContactCrawlImport + ":slot"
	ContactCrawlImportAttempts = 2
	ContactCrawlImportMaxBytes = 24 << 10
	ContactCrawlImportDrain    = 15 * time.Second
)

var ErrContactCrawlImportOccupied = errors.New("first-import work is already outstanding")

type ContactCrawlImportPayload struct {
	Event      json.RawMessage `json:"event"`
	Relay      string          `json:"relay"`
	ObservedAt time.Time       `json:"observed_at"`
	ValidUntil time.Time       `json:"valid_until"`
	Author     string          `json:"author"`
	ClaimToken string          `json:"crawl_claim_token"`
	Cooldown   time.Duration   `json:"cooldown_ns"`
}

// EnqueueContactCrawlImport reserves the existing queue's unique admission
// slot. Using a fresh job ID for each lease prevents a recovered worker from
// completing a different attempt through the normal queue completion path.
func (q *Queue) EnqueueContactCrawlImport(ctx context.Context, payload ContactCrawlImportPayload) error {
	if q == nil || q.pool == nil {
		return fmt.Errorf("contact crawl job queue is unavailable")
	}
	now := time.Now()
	if len(payload.Event) == 0 || len(payload.Event) > ContactCrawlImportMaxBytes ||
		!json.Valid(payload.Event) || strings.TrimSpace(payload.Relay) == "" ||
		payload.ObservedAt.IsZero() || payload.ValidUntil.After(payload.ObservedAt.Add(ContactCrawlImportDrain)) ||
		!payload.ValidUntil.After(now) || payload.ValidUntil.After(now.Add(ContactCrawlImportDrain)) ||
		payload.Author == "" || payload.ClaimToken == "" || payload.Cooldown <= 0 {
		return fmt.Errorf("contact crawl reservation has invalid input or deadline")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode first-import reservation: %w", err)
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
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))`, contactCrawlSlot).Scan(&locked); err != nil {
		return fmt.Errorf("lock first-import slot: %w", err)
	}
	if !locked {
		return ErrContactCrawlImportOccupied
	}
	// Terminal jobs remain available to existing metrics and retention.
	// Release just their unique slot, without recycling a row or job ID.
	if _, err := tx.Exec(ctx, `
		UPDATE jobs SET idempotency_key = NULL, payload = payload - 'event'
		WHERE idempotency_key = $1 AND status IN ('succeeded', 'dead')
	`, contactCrawlSlot); err != nil {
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
