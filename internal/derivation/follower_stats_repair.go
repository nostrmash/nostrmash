package derivation

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// A wide contact list can touch thousands of targets. Shared fixed
// stripes bound the graph's advisory lock footprint without capping valid
// signed lists. Multi-target writers acquire the distinct stripes once and
// in the same order. Take them before mutating edges or reading absolutes.
const followerStatsLockNamespace = 15702

func lockFollowerStatsTargets(ctx context.Context, tx pgx.Tx, pubkeys []string) error {
	_, err := tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock($2, stripe)
		FROM (
		    SELECT DISTINCT profile_follower_lock_stripe(pubkey) AS stripe
		    FROM unnest($1::text[]) pubkey ORDER BY stripe
		) targets
	`, pubkeys, followerStatsLockNamespace)
	if err != nil {
		return fmt.Errorf("lock follower stats targets: %w", err)
	}
	return nil
}

func tryLockFollowerStatsTarget(ctx context.Context, tx pgx.Tx, pubkey string) (bool, error) {
	var ok bool
	err := tx.QueryRow(ctx, `
		SELECT pg_try_advisory_xact_lock($2, profile_follower_lock_stripe($1))
	`, pubkey, followerStatsLockNamespace).Scan(&ok)
	return ok, err
}

func markFollowerStatsForRepair(ctx context.Context, tx pgx.Tx, pubkeys []string) error {
	if len(pubkeys) == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO pending_profile_stats_recomputes (pubkey, requires_public_stats)
		SELECT pubkey, true FROM unnest($1::text[]) pubkey ORDER BY pubkey
		ON CONFLICT (pubkey) DO UPDATE SET
		    requires_public_stats = true,
		    marked_at = GREATEST(clock_timestamp(), pending_profile_stats_recomputes.marked_at + interval '1 microsecond')
		WHERE pending_profile_stats_recomputes.claim_token IS NOT NULL
		   OR NOT pending_profile_stats_recomputes.requires_public_stats
	`, pubkeys)
	if err != nil {
		return fmt.Errorf("mark follower stats for absolute repair: %w", err)
	}
	return nil
}

// repairFollowerStatsTx keeps existing non-graph counters untouched. A missing
// header needs the complete baseline before clients can consider it ready.
// The sweeper holds the target advisory lock before taking either snapshot.
func (h *Handlers) repairFollowerStatsTx(ctx context.Context, tx pgx.Tx, pubkey string) error {
	weighting := h.engagementWeighting.normalized()
	tag, err := tx.Exec(ctx, `
		UPDATE profile_public_stats
		SET follower_count = (SELECT count(*) FROM follower_edges WHERE followed_pubkey = $1),
		    following_count = (SELECT count(*) FROM follower_edges WHERE follower_pubkey = $1),
		    trusted_follower_count = `+trustedFollowerCountSQL+`,
		    updated_at = clock_timestamp()
		WHERE pubkey = $1
	`, pubkey, weighting.MaxHops, weighting.UntrustedWeight)
	if err != nil {
		return fmt.Errorf("repair follower counters for %s: %w", pubkey, err)
	}
	if tag.RowsAffected() == 0 {
		return h.projectProfilePublicStatsForPubkeysTx(ctx, tx, []string{pubkey}, nil)
	}
	return nil
}
