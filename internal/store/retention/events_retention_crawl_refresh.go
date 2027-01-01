package retention

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

const (
	crawlRetireMaxChildren   = 512
	crawlRetireMaxChildBytes = 512 << 10
	crawlRetireMaxRawBytes   = 2 * nostr.ContactListWireBytes
	crawlRetireMaxPermit     = 15 * time.Second
)

var (
	ErrCrawlRetirementDeferred  = errors.New("scoped crawl retirement deferred")
	ErrCrawlRetirementOversized = errors.New("scoped crawl retirement exceeds its child allowance")
	ErrCrawlRetirementWAL       = errors.New("scoped crawl retirement WAL brake tripped")
)

// CrawlRetirementPermit is a separate, short-lived maintenance approval. The
// write reservation from the refresh is only a ceiling. It cannot authorize
// a later delete or stand in for observed pressure at retirement.
type CrawlRetirementPermit struct {
	EventID              string    `json:"event_id"`
	ValidUntil           time.Time `json:"valid_until"`
	PressureHealthyUntil time.Time `json:"pressure_healthy_until"`
	PressureSafe         bool      `json:"pressure_safe"`
	MaxWALBytes          int64     `json:"max_wal_bytes"`
	// ExpectedSpentAt makes a new operator grant compare-and-set against the
	// previous attempt. A nil token authorizes only the original reserve.
	ExpectedSpentAt *time.Time `json:"expected_spent_at,omitempty"`
	TrimOversized   bool       `json:"trim_oversized,omitempty"`
}

type CrawlRetirementResult struct {
	Settled    int
	Deleted    bool
	Trimmed    int64
	ChildRows  int64
	ChildBytes int64
	WALBytes   int64
}

// contactRetirementCandidate selects one unspent predecessor using the same
// eligibility criteria for both scheduling and execution.
const contactRetirementCandidate = `SELECT p.event_id FROM replaceable_event_purge p
 JOIN events e ON e.id=p.event_id
 JOIN contact_lists_latest l ON l.pubkey=e.pubkey AND l.event_id<>e.id
 WHERE p.crawl_retire_wal_bytes BETWEEN 1 AND 33554432
 AND p.crawl_retire_spent_at IS NULL AND p.crawl_retire_attempts=0 AND NOT p.crawl_retire_oversized
 AND e.kind=3 AND e.first_seen_at<$1
 AND NOT EXISTS(SELECT FROM jobs WHERE idempotency_key='derive_event_bundle:' || e.id
 AND (status IN ('pending','running') OR (status='dead' AND updated_at>$2)))
 ORDER BY p.crawl_retire_reserved_at,p.event_id LIMIT 1`

// NextContactRetirementWindow is a bounded read. It never claims a cursor or
// holds a database connection while the worker waits for fresh authority.
func (s *Retention) NextContactRetirementWindow(ctx context.Context, age, grace time.Time) (time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()
	var next time.Time
	err := s.pool.QueryRow(ctx, `SELECT greatest(statement_timestamp(),retirement_after)
 FROM contact_list_crawl_cursor WHERE id=1 AND EXISTS (`+contactRetirementCandidate+`)`, age, grace).Scan(&next)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil
	}
	return next, err
}

// RetireDueContact spends at most one original reservation. The caller
// supplies independent, expiring maintenance authority. A lost, oversized or
// previously spent attempt always requires separate recovery and fresh WAL.
func (s *Retention) RetireDueContact(ctx context.Context, age, grace, until time.Time, generation uint64, digest string, allowed func() bool) (CrawlRetirementResult, error) {
	var result CrawlRetirementResult
	if s == nil || s.pool == nil || generation == 0 || len(digest) != 64 || allowed == nil || !allowed() || !until.After(time.Now()) {
		return result, ErrCrawlRetirementDeferred
	}
	pick, stop := context.WithTimeout(ctx, 350*time.Millisecond)
	defer stop()
	var id string
	err := s.pool.QueryRow(pick, contactRetirementCandidate, age, grace).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	check := func(ctx context.Context, tx pgx.Tx) error {
		var pinned bool
		if err := tx.QueryRow(ctx, `SELECT generation=$1 AND digest IS NOT DISTINCT FROM $2 FROM lifecycle_claim_canonical_write()`, generation, digest).Scan(&pinned); err != nil {
			return err
		}
		if !pinned || !allowed() {
			return ErrCrawlRetirementDeferred
		}
		return nil
	}
	return s.purgeCrawlRefreshPredecessor(ctx, age, grace, CrawlRetirementPermit{EventID: id, ValidUntil: until, PressureHealthyUntil: until, PressureSafe: true, MaxWALBytes: 32 << 20}, check)
}

// PurgeCrawlRefreshPredecessor is the explicitly authorized recovery path.
func (s *Retention) PurgeCrawlRefreshPredecessor(
	ctx context.Context,
	supersededBefore, deadGraceBefore time.Time,
	permit CrawlRetirementPermit,
) (result CrawlRetirementResult, err error) {
	return s.purgeCrawlRefreshPredecessor(ctx, supersededBefore, deadGraceBefore, permit, nil)
}

func (s *Retention) purgeCrawlRefreshPredecessor(
	ctx context.Context,
	supersededBefore, deadGraceBefore time.Time,
	permit CrawlRetirementPermit, check func(context.Context, pgx.Tx) error,
) (result CrawlRetirementResult, err error) {
	if s == nil || s.pool == nil || s.reverser == nil || supersededBefore.IsZero() || deadGraceBefore.IsZero() {
		return result, fmt.Errorf("invalid crawl retirement target or retention grace")
	}
	now := time.Now()
	eventID := permit.EventID
	if !contactlist.ValidPubkey(eventID) || !permit.PressureSafe || !permit.PressureHealthyUntil.After(now) ||
		!permit.ValidUntil.After(now) || permit.ValidUntil.After(now.Add(crawlRetireMaxPermit)) ||
		permit.MaxWALBytes <= 0 || permit.MaxWALBytes > 32<<20 || (permit.TrimOversized && permit.ExpectedSpentAt == nil) {
		return result, fmt.Errorf("%w: missing, unhealthy or expired maintenance permit", ErrCrawlRetirementDeferred)
	}
	end := permit.ValidUntil
	if permit.PressureHealthyUntil.Before(end) {
		end = permit.PressureHealthyUntil
	}
	ctx, cancel := context.WithDeadline(ctx, end)
	defer cancel()

	claimCtx, stopClaim := context.WithTimeout(ctx, 350*time.Millisecond)
	defer stopClaim()
	var start string
	if err := s.pool.QueryRow(claimCtx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&start); err != nil {
		return result, fmt.Errorf("%w: cannot observe starting WAL: %v", ErrCrawlRetirementWAL, err)
	}
	walCap := permit.MaxWALBytes
	defer func() {
		observeCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 350*time.Millisecond)
		defer stop()
		var walErr error
		result.WALBytes, walErr = crawlRetirementWAL(observeCtx, s.pool, start)
		if walErr != nil || result.WALBytes > walCap {
			err = errors.Join(err, fmt.Errorf("%w at settlement: observed=%d limit=%d observation_error=%v", ErrCrawlRetirementWAL, result.WALBytes, walCap, walErr))
		}
	}()

	var spentAt time.Time
	var reservedBytes int64
	// Spend the existing reservation once before any cascade can generate
	// WAL, even if the maintenance process disappears after its attempt.
	// An expired worker or automatic retry cannot reuse the same reserve.
	err = pgx.BeginFunc(claimCtx, s.pool, func(tx pgx.Tx) error {
		if err := lifecycle.BindServingTransaction(claimCtx, tx); err != nil {
			return err
		}
		if check != nil {
			if err := check(claimCtx, tx); err != nil {
				return err
			}
		}
		return tx.QueryRow(claimCtx, `
		UPDATE replaceable_event_purge p
		SET crawl_retire_spent_at=statement_timestamp(),
		    crawl_retire_attempts=p.crawl_retire_attempts+1,
		    crawl_retire_wal_bytes=CASE WHEN $4::timestamptz IS NULL THEN p.crawl_retire_wal_bytes ELSE $5 END
		FROM events e
		WHERE p.event_id=$1 AND e.id=p.event_id AND e.kind=3 AND e.first_seen_at<$2
		  AND p.crawl_retire_wal_bytes IS NOT NULL
		  AND p.crawl_retire_spent_at IS NOT DISTINCT FROM $4::timestamptz
		  AND (NOT $6::boolean OR p.crawl_retire_oversized)
		  AND NOT EXISTS (
		      SELECT 1 FROM jobs WHERE idempotency_key='derive_event_bundle:' || e.id
		      AND (status IN ('pending','running') OR (status='dead' AND updated_at>$3))
		  )
		RETURNING p.crawl_retire_spent_at,p.crawl_retire_wal_bytes
		`, eventID, supersededBefore, deadGraceBefore, permit.ExpectedSpentAt, permit.MaxWALBytes, permit.TrimOversized).Scan(&spentAt, &reservedBytes)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return result, fmt.Errorf("%w: no matching due retirement reservation", ErrCrawlRetirementDeferred)
	}
	if err != nil {
		return result, fmt.Errorf("spend crawl retirement reserve: %w", err)
	}
	stopClaim()
	walCap = min(permit.MaxWALBytes, reservedBytes)

	defer func() {
		if !errors.Is(err, ErrCrawlRetirementOversized) {
			return
		}
		markCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 350*time.Millisecond)
		defer stop()
		markErr := pgx.BeginFunc(markCtx, s.pool, func(tx pgx.Tx) error {
			if err := lifecycle.BindServingTransaction(markCtx, tx); err != nil {
				return err
			}
			_, err := tx.Exec(markCtx, `UPDATE replaceable_event_purge SET crawl_retire_oversized=true
				WHERE event_id=$1 AND crawl_retire_spent_at=$2`, eventID, spentAt)
			return err
		})
		if markErr != nil {
			err = errors.Join(err, fmt.Errorf("record oversized retirement: %w", markErr))
		}
		metrics.IncContactListCrawlPubkey("retirement_oversized")
	}()

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return result, err
	}
	defer func() {
		rollbackCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 350*time.Millisecond)
		defer stop()
		_ = tx.Rollback(rollbackCtx)
	}()
	if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout='2s'; SET LOCAL lock_timeout='125ms'; SET LOCAL transaction_timeout='4s'; SET LOCAL enable_seqscan=off"); err != nil {
		return result, err
	}
	if err := lifecycle.BindServingTransaction(ctx, tx); err != nil {
		return result, err
	}
	if check != nil {
		if err := check(ctx, tx); err != nil {
			return result, err
		}
	}
	// Use the same lock order as ordinary superseded-event retention.
	var locked bool
	if err := tx.QueryRow(ctx, authorRecentDeleteLockSQL).Scan(&locked); err != nil {
		return result, err
	}
	if !locked {
		return result, lifecycle.ErrRetentionDeleteBusy
	}
	if err := lockCrawlRetirementPredecessor(ctx, tx, eventID, spentAt, supersededBefore, deadGraceBefore); err != nil {
		return result, err
	}
	if err := verifyCrawlSuccessor(ctx, tx, eventID); err != nil {
		return result, err
	}
	if err := checkCrawlRetirementWAL(ctx, tx, start, walCap); err != nil {
		return result, err
	}

	var trimmed int64
	if permit.TrimOversized {
		trimmed, result.ChildBytes, err = trimCrawlRetirementChildren(ctx, tx, eventID)
	} else {
		result.ChildRows, result.ChildBytes, err = checkCrawlRetirementChildren(ctx, tx, eventID)
		if err == nil {
			err = checkCrawlRetirementWAL(ctx, tx, start, walCap)
		}
		if err == nil {
			err = s.deleteCrawlRetirementPredecessor(ctx, tx, eventID, spentAt)
		}
	}
	if err != nil {
		return result, err
	}
	if err := checkCrawlRetirementWAL(ctx, tx, start, walCap); err != nil {
		return result, err
	}
	if check != nil {
		if err := check(ctx, tx); err != nil {
			return result, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return result, err
	}
	result.Deleted = !permit.TrimOversized
	result.Trimmed = trimmed
	if result.Deleted {
		result.Settled = 1
		metrics.IncContactListCrawlPubkey("retirement_completed")
	} else {
		metrics.IncContactListCrawlPubkey("retirement_trimmed")
	}
	return result, nil
}

func (s *Retention) deleteCrawlRetirementPredecessor(ctx context.Context, tx pgx.Tx, eventID string, spentAt time.Time) error {
	var author string
	var created int64
	var credited bool
	err := tx.QueryRow(ctx, `
 WITH removed AS (
  DELETE FROM events WHERE id=$1 AND kind=3 RETURNING id,pubkey,created_at
 ), retired AS (
  DELETE FROM applied_stat_deltas AS a USING removed AS r
  WHERE a.event_id=r.id AND a.projection='author_hourly_activity' RETURNING a.event_id
 )
 SELECT pubkey,created_at,EXISTS(SELECT FROM retired) FROM removed
 `, eventID).Scan(&author, &created, &credited)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: predecessor changed", ErrCrawlRetirementDeferred)
	}
	if err != nil {
		return fmt.Errorf("delete verified crawl predecessor: %w", err)
	}
	// Re-read the retained minimum in a new statement after taking the
	// profile lock, just as in ordinary superseded-event retention.
	if _, err := tx.Exec(ctx, "SELECT 1 FROM profile_public_stats WHERE pubkey=$1 FOR NO KEY UPDATE", author); err != nil {
		return err
	}
	if err := s.reverser.RefreshProfileTimeJoinedTx(ctx, tx, []string{author}); err != nil {
		return err
	}
	if credited {
		if err := retireHourlyCredits(ctx, tx, []string{author}, []int64{created}); err != nil {
			return err
		}
	}
	tag, err := tx.Exec(ctx, "DELETE FROM replaceable_event_purge WHERE event_id=$1 AND crawl_retire_spent_at=$2", eventID, spentAt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: lost retirement queue ownership", ErrCrawlRetirementDeferred)
	}
	return nil
}

func lockCrawlRetirementPredecessor(ctx context.Context, tx pgx.Tx, eventID string, spentAt, age, deadGrace time.Time) error {
	var author string
	err := tx.QueryRow(ctx, "SELECT pubkey FROM events WHERE id=$1 AND kind=3", eventID).Scan(&author)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: predecessor no longer exists", ErrCrawlRetirementDeferred)
	}
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "SELECT relay_intel_lock_coordinate($1, 3, '')", author); err != nil {
		return err
	}
	var ok bool
	// FOR UPDATE on the parent conflicts with FK KEY SHARE from ordinary
	// sightings and related inserts. A later READ COMMITTED statement sees
	// children committed before the lock was acquired.
	err = tx.QueryRow(ctx, `
		SELECT true FROM events e JOIN replaceable_event_purge p ON p.event_id=e.id
		WHERE e.id=$1 AND e.pubkey=$2 AND e.kind=3 AND e.first_seen_at<$3
		  AND p.crawl_retire_spent_at=$4 AND pg_column_size(e.raw_json)<=$5
		FOR UPDATE OF e,p
	`, eventID, author, age, spentAt, crawlRetireMaxRawBytes).Scan(&ok)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: predecessor or reserved claim no longer valid", ErrCrawlRetirementDeferred)
	}
	if err != nil {
		return err
	}

	err = tx.QueryRow(ctx, `
		SELECT EXISTS (
		    SELECT 1 FROM (VALUES ($2::text)) AS source(pubkey)
	`+nostr.NewestAcceptedContactListSQL+`
		    JOIN replaceable_state r ON r.pubkey=source.pubkey AND r.kind=3 AND r.d_tag=''
		    JOIN contact_lists_latest c ON c.pubkey=source.pubkey AND c.event_id=r.event_id
		    JOIN events old ON old.id=$1
		    WHERE NOT winner.verification_over_budget AND winner.id=r.event_id
              AND winner.created_at=r.created_at AND c.created_at=r.created_at
		      AND (old.created_at<r.created_at OR (old.created_at=r.created_at AND old.id>r.event_id))
		)
		AND NOT EXISTS (
		    SELECT 1 FROM jobs WHERE idempotency_key='derive_event_bundle:' || $1
		    AND (status IN ('pending','running') OR (status='dead' AND updated_at>$3))
		)
		AND NOT EXISTS (
		    SELECT 1 FROM relay_intel_repairs WHERE winner_event_id=$1
		    AND status IN ('pending','queued','running')
		)
	`, eventID, author, deadGrace).Scan(&ok)
	if err != nil {
		return fmt.Errorf("verify scoped retirement authority: %w", err)
	}
	if !ok {
		return fmt.Errorf("%w: current graph or derivation still needs the predecessor", ErrCrawlRetirementDeferred)
	}
	return nil
}

type crawlRetireQueryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func crawlRetirementWAL(ctx context.Context, db crawlRetireQueryRower, start string) (int64, error) {
	var wal int64
	err := db.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint", start).Scan(&wal)
	if err == nil && wal < 0 {
		err = fmt.Errorf("WAL insert location regressed")
	}
	return wal, err
}

func checkCrawlRetirementWAL(ctx context.Context, db crawlRetireQueryRower, start string, cap int64) error {
	wal, err := crawlRetirementWAL(ctx, db, start)
	if err != nil || wal > cap {
		return fmt.Errorf("%w: observed=%d limit=%d observation_error=%v", ErrCrawlRetirementWAL, wal, cap, err)
	}
	return nil
}

// The coordinate is held and the accepted head has just been fenced.
// Never discard the prior source on the strength of matching IDs alone.
func verifyCrawlSuccessor(ctx context.Context, tx pgx.Tx, old string) error {
	const limit = nostr.ContactListWireBytes
	var author, id string
	var created int64
	var raw, members []byte
	err := tx.QueryRow(ctx, `
 SELECT c.pubkey,c.event_id,c.created_at,e.raw_json,c.contacts_json
 FROM events p JOIN contact_lists_latest c ON c.pubkey=p.pubkey
 JOIN events e ON e.id=c.event_id AND e.pubkey=c.pubkey AND e.kind=3 AND e.created_at=c.created_at
 WHERE p.id=$1 AND octet_length(e.raw_json::text)<=$2 AND octet_length(c.contacts_json::text)<=$2
 AND NOT EXISTS (SELECT FROM event_attributes a WHERE a.event_id=e.id AND a.expires_at IS NOT NULL)
 FOR SHARE OF c,e`, old, 2*limit).Scan(&author, &id, &created, &raw, &members)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrCrawlRetirementDeferred
	}
	if err != nil {
		return err
	}
	var compact bytes.Buffer
	var targets []string
	if json.Compact(&compact, raw) != nil || json.Unmarshal(members, &targets) != nil || targets == nil {
		return ErrCrawlRetirementDeferred
	}
	proof := nostr.ValidateContactList(compact.Bytes(), nostr.Options{})
	if !proof.Valid() || proof.Event.Kind != 3 || proof.Event.Pubkey != author || proof.Event.CreatedAt != created || proof.Event.ID != id ||
		nostr.ParseEventAttributes(id, proof.Event.Tags).ExpiresAt != nil || !slices.Equal(contactlist.Targets(author, proof.Event.Tags), targets) {
		return ErrCrawlRetirementDeferred
	}
	rows, err := tx.Query(ctx, `SELECT followed_pubkey,source_event_id,contact_list_created_at FROM follower_edges WHERE follower_pubkey=$1 ORDER BY followed_pubkey LIMIT $2 FOR SHARE`, author, len(targets)+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	i := 0
	for rows.Next() {
		var target, source string
		var at int64
		if err := rows.Scan(&target, &source, &at); err != nil {
			return err
		}
		if i >= len(targets) || target != targets[i] || source != id || at != created {
			return ErrCrawlRetirementDeferred
		}
		i++
	}
	if rows.Err() != nil {
		return rows.Err()
	}
	if i != len(targets) {
		return ErrCrawlRetirementDeferred
	}
	return nil
}
