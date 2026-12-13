package derivation

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// lockFollowerStatsTargets orders locks exactly like the existing absolute
// stats writer. Take them before changing any edge used by the counts.
func lockFollowerStatsTargets(ctx context.Context, tx pgx.Tx, pubkeys []string) error {
	_, err := tx.Exec(ctx, `
		SELECT pg_advisory_xact_lock(hashtextextended(pubkey, 0) # hashtextextended($2, 1))
		FROM (SELECT DISTINCT pubkey COLLATE "C" AS pubkey FROM unnest($1::text[]) pubkey ORDER BY pubkey) sorted_targets
	`, pubkeys, pubkeyLockNamespaceProfilePublicStats)
	if err != nil {
		return fmt.Errorf("lock follower stats targets: %w", err)
	}
	return nil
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
