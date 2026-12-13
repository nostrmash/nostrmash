package store

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/model"
)

// These are implementation ceilings for the offline first-import mode.
// Actual production permit limits must be set using measured database cost.
const (
	ContactCrawlFirstImportMaxTargets   = 64
	ContactCrawlFirstImportMaxTagValues = 256
)

type crawlProjection func(context.Context, pgx.Tx, string) error

func (p crawlProjection) PublishCanonicalEventJobsTx(ctx context.Context, tx pgx.Tx, eventID string) error {
	return p(ctx, tx, eventID)
}

// InsertCrawledContactList atomically accepts and derives a first local list.
// Existing writers for this coordinate share the same transaction lock.
// The caller supplies the existing worker projections; no duplicate bundle
// is queued. A failed projection rolls back the canonical event as well.
func (s *PostgresStore) InsertCrawledContactList(
	ctx context.Context,
	claim jobs.Job,
	event model.Event,
	tags [][]string,
	relayURL string,
	project func(context.Context, pgx.Tx, string) error,
) (bool, error) {
	if s == nil || s.pool == nil || project == nil {
		return false, fmt.Errorf("crawl first-import admission is unavailable")
	}
	if event.Kind != 3 || !contactlist.ValidPubkey(event.Pubkey) || !contactlist.ValidPubkey(event.ID) || strings.TrimSpace(relayURL) == "" {
		return false, fmt.Errorf("crawl first import requires a validated kind-3 event and relay")
	}
	if !CrawlFirstImportFits(event.Pubkey, event.RawJSON, tags) {
		return false, nil
	}

	// Bound whole-attempt latency as well as each PG statement, including
	// lock waits and discovery rebuilds whose read cost depends on history.
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	// Read predecessor state in a new statement snapshot after waiting
	// for any ordinary author's prior transaction to commit.
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin crawl admission: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '2s'; SET LOCAL lock_timeout = '125ms'; SET LOCAL transaction_timeout = '4s'`); err != nil {
		return false, fmt.Errorf("set crawl admission timeouts: %w", err)
	}
	if err := jobs.LockContactCrawlImportTx(ctx, tx, claim); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `SELECT relay_intel_lock_coordinate($1, 3, '')`, event.Pubkey); err != nil {
		return false, fmt.Errorf("lock crawl admission coordinate: %w", err)
	}

	// Each predecessor probe can stop at its first indexed match. Reject
	// projected-only and accepted-but-underived prior lists alike. Any
	// tombstone covering the proposed list also defers it to ordinary ingest.
	var first bool
	err = tx.QueryRow(ctx, `
		SELECT NOT EXISTS (SELECT 1 FROM events WHERE pubkey = $1 AND kind = 3)
		   AND NOT EXISTS (SELECT 1 FROM replaceable_state WHERE pubkey = $1 AND kind = 3 AND d_tag = '')
		   AND NOT EXISTS (SELECT 1 FROM contact_lists_latest WHERE pubkey = $1)
		   AND NOT EXISTS (SELECT 1 FROM follower_edges WHERE follower_pubkey = $1)
		   AND NOT EXISTS (SELECT 1 FROM relay_config_heads WHERE pubkey = $1 AND source_kind = 3 AND d_tag = '')
		   AND NOT EXISTS (SELECT 1 FROM relay_role_memberships WHERE pubkey = $1 AND source_kind = 3 AND d_tag = '')
		   AND NOT relay_intel_deleted($1, 3, '', $2, $3)
		   AND NOT EXISTS (SELECT 1 FROM spam_accounts WHERE pubkey = $1)
	`, event.Pubkey, event.ID, event.CreatedAt).Scan(&first)
	if err != nil {
		return false, fmt.Errorf("check first-import predecessor: %w", err)
	}
	if !first {
		return false, nil
	}

	outcome, err := insertCanonicalEventTx(ctx, tx, event, tags, relayURL, event.FirstSeenAt, crawlProjection(project))
	if err != nil {
		return false, err
	}
	if !outcome.EventInserted {
		return false, nil
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit crawl first import: %w", err)
	}
	return true, nil
}

// CrawlFirstImportFits bounds payload, expanded tag rows and relationship
// writes independently. Even ignored tags count against the tag-value budget.
func CrawlFirstImportFits(author string, raw []byte, tags [][]string) bool {
	if len(raw) > jobs.ContactCrawlImportMaxBytes {
		return false
	}
	values := 0
	for _, tag := range tags {
		values += len(tag)
		if values > ContactCrawlFirstImportMaxTagValues {
			return false
		}
	}
	return len(contactlist.Targets(author, tags)) <= ContactCrawlFirstImportMaxTargets
}
