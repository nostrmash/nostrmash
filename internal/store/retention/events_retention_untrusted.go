package retention

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/store/retention/retentiondb"
)

// PurgeUntrustedAuthorEvents deletes a bounded batch of raw author-gated
// events (kinds 1/4/5/9802/10000/10003/30023) whose author is absent from
// trust_graph_snapshot and which are older than the operator's horizon. This
// is the months-scale complement to the ingest trust gate: the gate bounds
// future writes, this reclaims the untrusted residue the gate let through
// (open/shadow mode, pre-gate history, authors later dropped from the graph).
//
// Kind-1 replies linked in thread_edges are excluded: the ingest gate accepts
// those from any author when the parent already exists locally, and purging
// them would silently collapse conversation totals on Discover.
//
// Age is enforced on BOTH the author-claimed created_at (indexable via
// idx_events_kind_created) and the ingest-time first_seen_at, so a
// freshly-backfilled event with an ancient created_at is never purged before
// it has actually been resident for the horizon.
//
// Fail-safe: if trust_graph_snapshot is empty (never loaded, or wiped during
// a trust rebuild), nothing is deleted. Otherwise an empty graph would
// classify every author as untrusted and delete all authored content.
//
// Derivation safety mirrors the other retention purgers: an event is skipped
// while its derive_event_bundle job is pending/running, or dead and updated
// after deadGraceBefore.
//
// Trade-off (accepted, same as engagement retention): if an author becomes
// trusted later, their pre-trust history is gone locally and must be
// re-hydrated from relays.
//
// Before deleting, each candidate's incremental author-stat deltas are
// reversed (see IncrementalStatsReverser), same as
// PurgeExpiredEngagementEvents — most candidates here are kind=1 notes,
// which is the primary contributor to note_count / author_activity_daily /
// topic / media / hourly aggregates.
//
// The candidate set comes from untrusted_purge_candidates, filled by
// syncUntrustedPurgeCandidates. Selecting it must not anti-join the events
// table: that plan scaled with total events and timed out in production.
func (s *Retention) PurgeUntrustedAuthorEvents(
	ctx context.Context,
	olderThan time.Time,
	deadGraceBefore time.Time,
	limit int,
) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, fmt.Errorf("store is not initialized")
	}
	if limit <= 0 {
		return 0, fmt.Errorf("limit must be > 0")
	}
	if olderThan.IsZero() {
		return 0, fmt.Errorf("olderThan is required")
	}
	if deadGraceBefore.IsZero() {
		return 0, fmt.Errorf("deadGraceBefore is required")
	}

	syncStarted := time.Now()
	syncErr := s.syncUntrustedPurgeCandidates(ctx, olderThan)
	metrics.ObserveDBOperation("sync_untrusted_purge_candidates", dbResultFromErr(syncErr), time.Since(syncStarted))
	if syncErr != nil {
		return 0, fmt.Errorf("sync untrusted purge candidates: %w", syncErr)
	}

	started := time.Now()
	var rows int64
	err := s.guardedWithTx(ctx, func(tx pgx.Tx, q *retentiondb.Queries) error {
		// Replies can gain a thread edge after they were indexed. Drop them
		// from the candidate set so they cannot fill the delete batch.
		if _, err := tx.Exec(ctx, `
			DELETE FROM untrusted_purge_candidates c
			WHERE c.kind = 1
			  AND EXISTS (
			      SELECT 1 FROM thread_edges te WHERE te.child_event_id = c.event_id
			  )
		`); err != nil {
			return fmt.Errorf("drop untrusted reply candidates: %w", err)
		}
		ids, err := q.SelectUntrustedAuthorEventCandidates(ctx, retentiondb.SelectUntrustedAuthorEventCandidatesParams{
			CreatedBeforeUnix: olderThan.UTC().Unix(),
			FirstSeenBefore:   tsz(olderThan.UTC()),
			DeadGraceBefore:   tsz(deadGraceBefore.UTC()),
			RowLimit:          int32(limit),
		})
		if err != nil {
			return fmt.Errorf("select untrusted author event candidates: %w", err)
		}
		if len(ids) == 0 {
			return nil
		}
		eligible, err := lockUnprotectedUntrustedEvents(ctx, tx, ids)
		if err != nil {
			return err
		}
		rows, err = s.reverseAndDeleteTx(ctx, tx, q, eligible)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM untrusted_purge_candidates c WHERE c.event_id = ANY($1::text[])
			AND NOT EXISTS (SELECT FROM events WHERE id=c.event_id)`, ids); err != nil {
			return fmt.Errorf("drop purged untrusted candidates: %w", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM untrusted_purge_deferred c WHERE c.event_id = ANY($1::text[])
			AND NOT EXISTS (SELECT FROM events WHERE id=c.event_id)`, ids); err != nil {
			return fmt.Errorf("drop purged untrusted deferred: %w", err)
		}
		return nil
	})
	metrics.ObserveDBOperation("purge_untrusted_author_events", dbResultFromErr(err), time.Since(started))
	if err != nil {
		return 0, fmt.Errorf("purge untrusted author events: %w", err)
	}
	return rows, nil
}

func lockUnprotectedUntrustedEvents(ctx context.Context, tx pgx.Tx, ids []string) ([]string, error) {
	// An evidence reservation takes a foreign-key lock on the canonical row.
	// A separate read after locking sees any reservation that won the race.
	rows, err := tx.Query(ctx, `SELECT id FROM events WHERE id=ANY($1::text[]) ORDER BY id FOR UPDATE SKIP LOCKED`, ids)
	if err != nil {
		return nil, fmt.Errorf("lock untrusted author events: %w", err)
	}
	locked, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(locked) == 0 {
		return locked, err
	}
	rows, err = tx.Query(ctx, `SELECT e.id FROM events e WHERE e.id=ANY($1::text[])
		AND NOT EXISTS (SELECT FROM lifecycle_reference_reservations r WHERE r.event_id=e.id)`, locked)
	if err != nil {
		return nil, fmt.Errorf("recheck untrusted event custody: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}
