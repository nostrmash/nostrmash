package nip05

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/relayintel"
)

// Config controls the verification loop.
type Config struct {
	Enabled         bool
	Interval        time.Duration
	Batch           int
	Timeout         time.Duration
	RecheckInterval time.Duration
}

// RunLoop verifies due NIP-05 rows until ctx is cancelled.
func RunLoop(ctx context.Context, pool *pgxpool.Pool, cfg Config, log func(string, ...any)) {
	if pool == nil || !cfg.Enabled {
		if log != nil {
			log("nip05_verification_disabled")
		}
		return
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 5 * time.Minute
	}
	if cfg.Batch <= 0 {
		cfg.Batch = 25
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 8 * time.Second
	}
	if cfg.RecheckInterval <= 0 {
		cfg.RecheckInterval = 7 * 24 * time.Hour
	}
	fetcher := NewFetcher(cfg.Timeout)
	if log != nil {
		log("nip05_verification_enabled", "interval", cfg.Interval.String(), "batch", cfg.Batch)
	}
	runOnce(ctx, pool, fetcher, cfg, log)
	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runOnce(ctx, pool, fetcher, cfg, log)
		}
	}
}

type dueRow struct {
	Pubkey       string
	NIP05        string
	Domain       string
	FailureCount int
	ClaimedAt    time.Time
}

func runOnce(ctx context.Context, pool *pgxpool.Pool, fetcher *Fetcher, cfg Config, log func(string, ...any)) {
	rows, err := claimDue(ctx, pool, cfg.Batch)
	if err != nil {
		reportLoopFailure(ctx, log, "claim_due", err)
		return
	}
	for _, row := range rows {
		local, domain, ok := splitNIP05(row.NIP05)
		if !ok {
			domain = row.Domain
		}
		checkCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
		result := fetcher.Check(checkCtx, local, domain, row.Pubkey)
		cancel()
		if err := storeResult(ctx, pool, row, result, cfg.RecheckInterval); err != nil {
			reportLoopFailure(ctx, log, "store_result", err)
		}
	}
}

func reportLoopFailure(ctx context.Context, log func(string, ...any), operation string, err error) {
	if ctx.Err() != nil {
		return
	}
	metrics.IncWorkerBackgroundLoopError("nip05_verification")
	if log != nil {
		var sqlState interface{ SQLState() string }
		state := ""
		if errors.As(err, &sqlState) {
			state = sqlState.SQLState()
		}
		log("nip05_verification_failed", "operation", operation, "sqlstate", state)
	}
}

func claimDue(ctx context.Context, pool *pgxpool.Pool, batch int) ([]dueRow, error) {
	rows, err := pool.Query(ctx, `
		UPDATE nip05_verifications AS v
		SET next_check_at = now() + interval '2 minutes',
		    updated_at = GREATEST(clock_timestamp(), v.updated_at + interval '1 microsecond')
		WHERE v.pubkey IN (
			SELECT pubkey
			FROM nip05_verifications
			WHERE next_check_at <= now()
			  AND status <> 'blocked'
			ORDER BY next_check_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		RETURNING v.pubkey, v.nip05, v.domain, v.failure_count, v.updated_at
	`, batch)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]dueRow, 0, batch)
	for rows.Next() {
		var row dueRow
		if err := rows.Scan(&row.Pubkey, &row.NIP05, &row.Domain, &row.FailureCount, &row.ClaimedAt); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func storeResult(ctx context.Context, pool *pgxpool.Pool, row dueRow, result Result, recheck time.Duration) (err error) {
	started := time.Now()
	defer func() { observeSearchWrite(ctx, "nip05_store_result", started, err) }()
	failures := row.FailureCount
	status := result.Status
	next := time.Now().UTC().Add(recheck)
	switch status {
	case StatusVerified, StatusMismatch:
		failures = 0
	case StatusNotFound:
		failures = 0
		next = time.Now().UTC().Add(24 * time.Hour)
	case StatusInvalid:
		failures++
		next = time.Now().UTC().Add(24 * time.Hour)
	default:
		failures++
		backoff := 15 * time.Minute
		for i := 1; i < failures && backoff < 30*24*time.Hour; i++ {
			backoff *= 2
		}
		if backoff > 30*24*time.Hour {
			backoff = 30 * 24 * time.Hour
		}
		next = time.Now().UTC().Add(backoff)
		if failures >= 8 {
			status = StatusBlocked
			next = time.Now().UTC().Add(30 * 24 * time.Hour)
		} else if status == "" {
			status = StatusUnreachable
		}
	}
	// Fence a response against its exact claim. A profile update or a later
	// worker claim can replace the verification while the fetch is in flight.
	tx, err := lifecycle.BeginServingTx(ctx, pool)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var previous string
	err = tx.QueryRow(ctx, `
		WITH active AS MATERIALIZED (
			SELECT pubkey, status FROM nip05_verifications
			WHERE pubkey=$1 AND nip05=$6 AND updated_at=$7 FOR UPDATE
		)
		UPDATE nip05_verifications v
		SET status = $2,
		    checked_at = now(),
		    next_check_at = $3,
		    failure_count = $4,
		    last_error_code = $5,
		    updated_at = GREATEST(clock_timestamp(), v.updated_at + interval '1 microsecond')
		FROM active WHERE v.pubkey=active.pubkey
		RETURNING active.status
	`, row.Pubkey, status, next, failures, result.ErrorCode, row.NIP05, row.ClaimedAt).Scan(&previous)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if previous != status {
		if err := markProfileSearchDirty(ctx, tx, row.Pubkey); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func splitNIP05(value string) (local, domain string, ok bool) {
	value = strings.TrimSpace(strings.ToLower(value))
	local, domain, ok = strings.Cut(value, "@")
	if !ok || local == "" || domain == "" || strings.Contains(domain, "@") {
		return "", "", false
	}
	return local, domain, true
}

// SplitIdentifier parses a NIP-05 identifier. "_" is a valid local part.
func SplitIdentifier(value string) (local, domain string, ok bool) {
	return splitNIP05(value)
}

// SchedulePending changes an identifier and invalidates search in the same transaction.
func SchedulePending(ctx context.Context, pool *pgxpool.Pool, pubkey, identifier string) (err error) {
	if pool == nil {
		return fmt.Errorf("pool is nil")
	}
	started := time.Now()
	defer func() { observeSearchWrite(ctx, "nip05_schedule_pending", started, err) }()
	tx, err := lifecycle.BeginServingTx(ctx, pool)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := SchedulePendingTx(ctx, tx, pubkey, identifier, true); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// SchedulePendingTx also invalidates search when the identifier is changed or
// cleared. The caller must own the profile projection and bind tx to serving
// authority before changing any rows.
func SchedulePendingTx(ctx context.Context, tx pgx.Tx, pubkey, identifier string, searchEnabled bool) error {
	_, domain, ok := splitNIP05(identifier)
	if !ok {
		tag, err := tx.Exec(ctx, `DELETE FROM nip05_verifications WHERE pubkey = $1`, pubkey)
		if err != nil || !searchEnabled || tag.RowsAffected() == 0 {
			return err
		}
		return markProfileSearchDirty(ctx, tx, pubkey)
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO nip05_verifications (pubkey, nip05, domain, status, next_check_at, failure_count)
		VALUES ($1, $2, $3, 'pending', now(), 0)
		ON CONFLICT (pubkey) DO UPDATE
		SET nip05 = EXCLUDED.nip05,
		    domain = EXCLUDED.domain,
		    status = 'pending',
		    checked_at = NULL,
		    next_check_at = now(),
		    failure_count = 0,
		    last_error_code = '',
		    updated_at = GREATEST(clock_timestamp(), nip05_verifications.updated_at + interval '1 microsecond')
		WHERE nip05_verifications.nip05 IS DISTINCT FROM EXCLUDED.nip05
	`, pubkey, strings.ToLower(strings.TrimSpace(identifier)), domain)
	if err != nil || !searchEnabled || tag.RowsAffected() == 0 {
		return err
	}
	return markProfileSearchDirty(ctx, tx, pubkey)
}

func markProfileSearchDirty(ctx context.Context, tx pgx.Tx, pubkey string) (err error) {
	started := time.Now()
	defer func() { observeSearchWrite(ctx, "nip05_mark_search_dirty", started, err) }()
	synthetic, err := relayintel.LookupSynthetic(ctx, tx, pubkey)
	if err != nil {
		return fmt.Errorf("check NIP-05 search eligibility: %w", err)
	}
	if synthetic {
		return nil
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO pending_meilisearch_syncs (event_id, kind, marked_at)
		SELECT e.id, e.kind, clock_timestamp()
		FROM profiles_latest p
		JOIN events e ON e.id = p.metadata_event_id
		WHERE p.pubkey = $1
		  AND e.kind = 0
		ON CONFLICT (event_id) DO UPDATE
		SET marked_at = GREATEST(clock_timestamp(), pending_meilisearch_syncs.marked_at)
	`, pubkey)
	if err != nil {
		return fmt.Errorf("mark NIP-05 profile search dirty: %w", err)
	}
	return nil
}

func observeSearchWrite(ctx context.Context, operation string, started time.Time, err error) {
	result := "ok"
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		result = "error"
	}
	metrics.ObserveDBOperation(operation, result, time.Since(started))
}
