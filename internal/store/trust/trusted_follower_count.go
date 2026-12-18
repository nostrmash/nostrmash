package trust

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/metrics"
)

// TrustedFollowerPolicy is the inclusion gate for trusted_follower_count.
// MaxHops and UntrustedWeight match discovery engagement weighting.
// TrustWeighted is not a gate: membership in the published trust graph is
// the bar even when discovery scoring is still counting every engager as 1.
// A positive UntrustedWeight counts every non-self follower as one person.
// Zero counts only followers whose published hop is within MaxHops.
// Self-follows never count.
type TrustedFollowerPolicy struct {
	MaxHops         int
	UntrustedWeight float64
}

func (p TrustedFollowerPolicy) normalized() TrustedFollowerPolicy {
	if p.MaxHops <= 0 {
		p.MaxHops = 3
	}
	if p.UntrustedWeight < 0 {
		p.UntrustedWeight = 0
	}
	return p
}

// SetTrustedFollowerUntrustedWeight stores the weight RefreshTrustGraphSnapshot
// uses when it recounts trusted followers. The hop limit is the maxHops
// argument of that refresh, which is the same TRUST_MAX_HOPS value.
func (s *Trust) SetTrustedFollowerUntrustedWeight(weight float64) {
	if s == nil {
		return
	}
	if weight < 0 {
		weight = 0
	}
	s.trustedFollowerUntrustedWeight = weight
}

func (s *Trust) trustedFollowerPolicy(maxHops int) TrustedFollowerPolicy {
	weight := 0.0
	if s != nil {
		weight = s.trustedFollowerUntrustedWeight
	}
	return TrustedFollowerPolicy{MaxHops: maxHops, UntrustedWeight: weight}
}

// RecountTrustedFollowerCounts rewrites trusted_follower_count from
// follower_edges and the published trust graph. It runs off the request
// path: a pubkey entering the graph can follow many accounts, and that
// recount must not sit inside an HTTP handler or the snapshot transaction.
// The write is absolute, so repeating it heals drift from an in-flight
// contact-list delta.
func RecountTrustedFollowerCounts(ctx context.Context, pool *pgxpool.Pool, policy TrustedFollowerPolicy) error {
	if pool == nil {
		return fmt.Errorf("recount trusted followers: pool is nil")
	}
	policy = policy.normalized()
	var err error
	for attempt := 1; attempt <= 3; attempt++ {
		err = recountTrustedFollowerCountsOnce(ctx, pool, policy)
		if !isDeadlock(err) || attempt == 3 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * 50 * time.Millisecond):
		}
	}
	return err
}

func isDeadlock(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40P01"
}

func recountTrustedFollowerCountsOnce(ctx context.Context, pool *pgxpool.Pool, policy TrustedFollowerPolicy) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin trusted follower recount: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := setTrustHeavyStatementTimeout(ctx, tx); err != nil {
		return err
	}

	// Compute count and row witness in the same statement snapshot. An
	// intervening stats writer changes xmin. PostgreSQL rechecks the UPDATE
	// predicate after any row-lock wait, so a stale absolute count cannot
	// overwrite a newer edge delta. Queue those targets for a fresh repair.
	if _, err := tx.Exec(ctx, `
		CREATE TEMP TABLE trusted_follower_changes (
			pubkey text PRIMARY KEY,
			n bigint NOT NULL,
			stats_xmin xid
		) ON COMMIT DROP
	`); err != nil {
		return fmt.Errorf("create trusted follower recount table: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		WITH counted AS (
			SELECT fe.followed_pubkey AS pubkey, COUNT(*) AS n
			FROM follower_edges fe
			LEFT JOIN trust_pubkeys_latest t ON t.pubkey = fe.follower_pubkey
			WHERE fe.follower_pubkey <> fe.followed_pubkey
			  AND fe.follower_pubkey NOT IN (SELECT pubkey FROM spam_accounts)
			  AND ($1::double precision > 0 OR t.min_hops <= $2::int)
			GROUP BY fe.followed_pubkey
		)
		INSERT INTO trusted_follower_changes (pubkey, n, stats_xmin)
		SELECT COALESCE(c.pubkey, pps.pubkey), COALESCE(c.n, 0), pps.xmin
		FROM counted c
		FULL JOIN profile_public_stats pps USING (pubkey)
		WHERE pps.trusted_follower_count IS DISTINCT FROM COALESCE(c.n, 0)
	`, policy.UntrustedWeight, policy.MaxHops); err != nil {
		return fmt.Errorf("count trusted followers: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		WITH updated AS (
			UPDATE profile_public_stats pps
			SET trusted_follower_count = c.n, updated_at = clock_timestamp()
			FROM trusted_follower_changes c
			WHERE pps.pubkey = c.pubkey AND pps.xmin = c.stats_xmin
			  AND c.n <= pps.follower_count
			RETURNING pps.pubkey
		)
		INSERT INTO pending_profile_stats_recomputes (pubkey, requires_public_stats)
		SELECT c.pubkey, true FROM trusted_follower_changes c
		WHERE NOT EXISTS (SELECT 1 FROM updated u WHERE u.pubkey = c.pubkey)
		ORDER BY c.pubkey
		ON CONFLICT (pubkey) DO UPDATE SET
		    requires_public_stats = true,
		    marked_at = GREATEST(clock_timestamp(), pending_profile_stats_recomputes.marked_at + interval '1 microsecond')
		WHERE pending_profile_stats_recomputes.claim_token IS NOT NULL
		   OR NOT pending_profile_stats_recomputes.requires_public_stats
	`)
	if err != nil {
		return fmt.Errorf("apply witnessed trusted follower counts: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit trusted follower recount: %w", err)
	}
	metrics.ObserveProfileDirtyRows("trusted_follower_recount", tag.RowsAffected())
	return nil
}
