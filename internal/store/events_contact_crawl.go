package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/qualification"
	"github.com/nostrmash/nostrmash/internal/store/trust"
)

const contactPublicationDirtyLimit = 15360

var ErrContactExecutionTimeout = errors.New("contact transaction rolled back before commit")

var ErrContactCrawlWALBudget = errors.New("contact crawl WAL brake tripped")

type ContactCrawlImportWork struct {
	CriticalRecovery     bool
	MutationToken        string
	Control              func() bool
	Authority            LifecycleProposalRef
	MaxWALBytes          int64
	WALStartLSN          string
	RefreshPredecessorID string
	RetirementWALBytes   int64
	Preflight            func(context.Context, pgx.Tx, []string) error
	Project              func(context.Context, pgx.Tx, string, []string) error
	MarkCurrent          func(context.Context, pgx.Tx) error
}

// FenceContactCrawl keeps queued crawl work and canonical projection under
// the same graph policy. An old reservation cannot cross a generation cut.
func FenceContactCrawl(ctx context.Context, tx pgx.Tx, authority LifecycleProposalRef) error {
	policy, _, err := claimExpectedLifecycle(ctx, tx, authority)
	if err != nil || policy == nil {
		return err
	}
	intent := policy.AcquisitionIntent(lifecycle.Background, 3)
	if !policy.Features[lifecycle.Graph] || (intent != lifecycle.CanonicalCandidate && intent != lifecycle.CurrentCandidate) {
		return ErrLifecycleGeneration
	}
	if policy.State != nil && (policy.State.Graph.AcquireScope != lifecycle.BroadScope ||
		policy.State.Graph.ProjectionScope != lifecycle.BroadScope ||
		policy.State.Budget != nil && policy.State.Budget.GraphBytes != nil) {
		return ErrLifecycleGeneration
	}
	return nil
}

type crawlProjection func(context.Context, pgx.Tx, string) error

func (p crawlProjection) PublishCanonicalEventJobsTx(ctx context.Context, tx pgx.Tx, eventID string) error {
	return p(ctx, tx, eventID)
}

// InsertCrawledContactList atomically accepts and derives a bounded local list.
// Existing writers for this coordinate share the same transaction lock.
// The caller supplies the existing worker projections; no duplicate bundle
// is queued. A failed projection rolls back the canonical event as well.
func (s *PostgresStore) InsertCrawledContactList(
	ctx context.Context,
	claim jobs.Job,
	event model.Event,
	tags [][]string,
	relayURL string,
	work ContactCrawlImportWork,
) (persisted bool, err error) {
	refresh := work.RefreshPredecessorID != ""
	if s == nil || s.pool == nil || work.Project == nil || work.Preflight == nil || work.MaxWALBytes <= 0 || work.WALStartLSN == "" ||
		(refresh && (work.MarkCurrent == nil || work.RetirementWALBytes != jobs.ContactCrawlRetirementWAL || !contactlist.ValidPubkey(work.RefreshPredecessorID))) ||
		(!refresh && work.RetirementWALBytes != 0) {
		return false, fmt.Errorf("crawl first-import admission is unavailable")
	}
	if event.Kind != 3 || !contactlist.ValidPubkey(event.Pubkey) || !contactlist.ValidPubkey(event.ID) || strings.TrimSpace(relayURL) == "" {
		return false, fmt.Errorf("crawl first import requires a validated kind-3 event and relay")
	}
	if len(event.RawJSON) > jobs.ContactCrawlImportMaxBytes {
		return false, nil
	}

	// Recheck the latest accepted author after taking the coordinate lock
	// at READ COMMITTED. Observed-counter enrollment uses the same graph
	// locking protocol and requires fresh statement snapshots.
	transactionBudget := 4 * time.Second
	if len(event.RawJSON) > 256<<10 {
		// Near-envelope work can exhaust four seconds even when each
		// statement is bounded. Keep the grant's earlier deadline, the
		// short lock timeout, the WAL brake and the final authority check.
		transactionBudget = 8 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, transactionBudget)
	defer cancel()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin crawl admission: %w", err)
	}
	backend := tx.Conn().PgConn().PID()
	committed, commitStarted := false, false
	defer func() {
		// Record attempted work after rollback or commit, even if the
		// permit canceled SQL. Aborted transactions also generated WAL.
		observeCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 350*time.Millisecond)
		defer stop()
		rollbackErr := tx.Rollback(observeCtx)
		// Never infer settlement from a timeout during COMMIT. Before
		// COMMIT, prove rollback or termination before measuring final WAL.
		var pgErr *pgconn.PgError
		serverTimeout := errors.As(err, &pgErr) && pgErr.Code == "25P04"
		if !commitStarted && (errors.Is(err, context.DeadlineExceeded) || serverTimeout) {
			stopped := rollbackErr == nil
			if !stopped {
				var gone bool
				// The driver can discard a connection when cancellation wins
				// the race with PostgreSQL's transaction timeout.
				for probe := 0; probe < 4; probe++ {
					if e := s.pool.QueryRow(observeCtx, `SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE pid=$1)`, backend).Scan(&gone); e != nil {
						break
					}
					if gone {
						stopped = true
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			if stopped {
				err = errors.Join(err, ErrContactExecutionTimeout)
			}
		}
		wal, readErr := contactCrawlWALSince(observeCtx, s.pool, work.WALStartLSN)
		if readErr != nil {
			err = errors.Join(err, fmt.Errorf("%w: cannot observe first-import settlement: %v", ErrContactCrawlWALBudget, readErr))
			return
		}
		metrics.ObserveContactCrawlWAL(wal, committed)
		if committed && err == nil && !work.CriticalRecovery && work.MutationToken != "" && wal >= 0 && wal <= work.MaxWALBytes && work.Control != nil && work.Control() {
			// The original reservation is already durable. Failure of this
			// optional reduction leaves the longer interval intact.
			_ = pgx.BeginFunc(observeCtx, s.pool, func(tx pgx.Tx) error {
				if e := FenceContactCrawl(observeCtx, tx, work.Authority); e != nil {
					return e
				}
				if e := jobs.LockContactCrawlImportTx(observeCtx, tx, claim); e != nil {
					return e
				}
				_, e := tx.Exec(observeCtx, `UPDATE contact_list_crawl_cursor
 SET mutation_after=least(mutation_after,clock_timestamp()+make_interval(secs=>$2)),mutation_token=NULL
 WHERE id=1 AND mutation_token=$1::uuid AND mutation_after IS NOT NULL`, work.MutationToken, contactMutationDelay(wal).Seconds())
				return e
			})
		}
		if wal > work.MaxWALBytes && !errors.Is(err, ErrContactCrawlWALBudget) {
			err = errors.Join(err, fmt.Errorf("%w after settlement: %d bytes exceeds %d", ErrContactCrawlWALBudget, wal, work.MaxWALBytes))
		}
	}()
	timeouts := fmt.Sprintf(`SET LOCAL statement_timeout = '2s'; SET LOCAL lock_timeout = '125ms'; SET LOCAL transaction_timeout = '%dms'`,
		transactionBudget.Milliseconds())
	if _, err := tx.Exec(ctx, timeouts); err != nil {
		return false, fmt.Errorf("set crawl admission timeouts: %w", err)
	}
	if err := FenceContactCrawl(ctx, tx, work.Authority); err != nil {
		return false, err
	}
	if work.CriticalRecovery {
		var active bool
		if err := tx.QueryRow(ctx, `SELECT is_active FROM trust_seeds WHERE pubkey=$1 FOR SHARE`, event.Pubkey).Scan(&active); err != nil || !active {
			return false, ErrContactMutationHeld
		}
	}
	if err := jobs.LockContactCrawlImportTx(ctx, tx, claim); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `SELECT relay_intel_lock_coordinate($1, 3, '')`, event.Pubkey); err != nil {
		return false, fmt.Errorf("lock crawl admission coordinate: %w", err)
	}

	var previous []string
	var predecessorID string
	var unchanged bool
	if refresh {
		previous, predecessorID, unchanged, err = crawlRefreshPredecessorTx(ctx, tx, event, tags)
		if err != nil || previous == nil || predecessorID != work.RefreshPredecessorID {
			return false, err
		}
	} else {
		first, err := firstCrawlPredecessorAbsent(ctx, tx, event)
		if err != nil || !first {
			return false, err
		}
	}
	if refresh && !unchanged {
		// An older scoped predecessor may have become current again after
		// a deletion. Its existing obligation belongs to lifecycle recovery.
		// Leave both the original CAS and current projection untouched.
		var reserved bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM replaceable_event_purge WHERE event_id=$1 AND crawl_retire_wal_bytes IS NOT NULL)`, predecessorID).Scan(&reserved); err != nil || reserved {
			return false, err
		}
		if err := jobs.CheckContactCrawlRetirementCapacity(ctx, tx); err != nil {
			return false, err
		}
	}
	if !unchanged {
		if work.Control != nil {
			if !work.Control() {
				return false, ErrContactMutationHeld
			}
			if err := contactPublicationWindow(ctx, tx); err != nil {
				return false, err
			}
		}
		if err := work.Preflight(ctx, tx, previous); err != nil {
			return false, err
		}
	}
	wal, err := contactCrawlWALSince(ctx, tx, work.WALStartLSN)
	if err != nil {
		return false, err
	}
	if wal > work.MaxWALBytes {
		return false, fmt.Errorf("%w before canonical write: %d bytes exceeds %d", ErrContactCrawlWALBudget, wal, work.MaxWALBytes)
	}

	if unchanged {
		if err := work.MarkCurrent(ctx, tx); err != nil {
			return false, err
		}
	} else {
		outcome, err := insertCanonicalEventTx(ctx, tx, event, tags, relayURL, event.FirstSeenAt, crawlProjection(
			func(ctx context.Context, tx pgx.Tx, eventID string) error {
				return work.Project(ctx, tx, eventID, previous)
			},
		))
		if err != nil || !outcome.EventInserted {
			return false, err
		}
		if refresh {
			tag, err := tx.Exec(ctx, `
				UPDATE replaceable_event_purge
				SET crawl_retire_wal_bytes = $2, crawl_retire_reserved_at = now()
				WHERE event_id = $1 AND crawl_retire_wal_bytes IS NULL
			`, predecessorID, work.RetirementWALBytes)
			if err != nil {
				return false, fmt.Errorf("reserve scoped retirement for refreshed predecessor: %w", err)
			}
			if tag.RowsAffected() != 1 {
				return false, fmt.Errorf("refreshed predecessor did not enter scoped retirement")
			}
		}
	}
	if work.Control != nil && !unchanged {
		var burst bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM qualified_audience_dirty_targets OFFSET $1 LIMIT 1)", contactPublicationDirtyLimit).Scan(&burst); err != nil {
			return false, err
		}
		if burst {
			if !work.Control() {
				return false, ErrContactMutationHeld
			}
			ok, err := trust.RepairContactBurstTx(ctx, tx, event.Pubkey, previous, contactlist.Targets(event.Pubkey, tags), contactPublicationDirtyLimit)
			if err != nil {
				return false, err
			}
			if !ok {
				return false, ErrContactMutationHeld
			}
		}
	}
	wal, err = contactCrawlWALSince(ctx, tx, work.WALStartLSN)
	if err != nil {
		return false, err
	}
	if wal > work.MaxWALBytes {
		return false, fmt.Errorf("%w before commit: %d bytes exceeds %d", ErrContactCrawlWALBudget, wal, work.MaxWALBytes)
	}
	if work.Control != nil {
		if err := contactPublicationWindow(ctx, tx); err != nil {
			return false, err
		}
		if !work.Control() {
			return false, ErrContactMutationHeld
		}
	}
	commitStarted = true
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit crawl first import: %w", err)
	}
	committed = true
	return !unchanged, nil
}

func firstCrawlPredecessorAbsent(ctx context.Context, db crawlWinnerReader, event model.Event) (bool, error) {
	var first bool
	err := db.QueryRow(ctx, `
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
	return first, nil
}

func contactCrawlWALSince(ctx context.Context, db crawlWinnerReader, startLSN string) (int64, error) {
	var bytes int64
	err := db.QueryRow(ctx, `
		SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint
	`, startLSN).Scan(&bytes)
	if err != nil {
		return 0, fmt.Errorf("observe first-import WAL: %w", err)
	}
	if bytes < 0 {
		return 0, fmt.Errorf("first-import WAL insert location regressed")
	}
	return bytes, nil
}

// The publisher owns the exclusive session lock. Never block its work
// behind a queued graph job. Count a bounded prefix including our writes.
func contactPublicationWindow(ctx context.Context, tx pgx.Tx) error {
	var granted bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock_shared(15704,1)`).Scan(&granted); err != nil {
		return err
	}
	if !granted {
		return ErrContactMutationHeld
	}
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM qualified_audience_publication p
 CROSS JOIN read_qualified_follower_count(NULL::text,true) r
 WHERE p.singleton AND p.policy=`+qualification.ScopeSQL+` AND p.phase='ready' AND NOT p.invalidated AND p.expires_at>clock_timestamp()+interval '20 minutes'
 AND r.status='ready' AND r.generation=p.generation)
 AND NOT EXISTS(SELECT FROM qualified_audience_dirty_targets OFFSET $1 LIMIT 1)`, contactPublicationDirtyLimit).Scan(&granted); err != nil {
		return err
	}
	if !granted {
		return ErrContactMutationHeld
	}
	return nil
}
