package derivation

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/model"
)

// ErrContactCrawlImportDeferred identifies a candidate outside the
// bounded first-import envelope. Ordinary ingestion remains unrestricted.
var ErrContactCrawlImportDeferred = errors.New("contact list exceeds the first-import derivation envelope")

// DeriveContactCrawlFirstImportTx uses the normal worker's projection and
// policy settings. Any nested transaction is a savepoint. There is no
// partially committed canonical or graph state and no eventual graph bundle
// behind a stopped crawl permit.
func (h *Handlers) DeriveContactCrawlFirstImportTx(
	ctx context.Context,
	tx pgx.Tx,
	event model.Event,
	tags [][]string,
) error {
	if h == nil || h.pool == nil || tx == nil || event.Kind != 3 {
		return fmt.Errorf("contact crawl derivation is unavailable")
	}
	importer := *h
	importer.pool, importer.firstImport = tx, true
	targets := contactlist.Targets(event.Pubkey, tags)
	impacted := contactListImpactedPubkeys(event.Pubkey, nil, targets)

	// Acquire the missing-reference fence before any projections. An
	// obviously over-budget repair candidate can then roll back immediately
	// rather than writing counters and graph rows before the bundle reaches
	// its regular repair step.
	if err := importer.RepairUnresolvedReferences(ctx, event.ID); err != nil {
		return err
	}
	if err := importer.DeriveEventBundle(ctx, event.ID); err != nil {
		return err
	}
	// The ordinary graph projection dirties discovery even when counters
	// are incremental. Own and rebuild these keys now instead of leaving
	// a variable amount of graph-derived work after a pause. A pre-existing
	// sweeper claim is a deferral; never delete or take over its claim.
	var claimed bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
		    SELECT 1 FROM pending_profile_stats_recomputes
		    WHERE pubkey = ANY($1::text[]) AND claim_token IS NOT NULL
		)
	`, impacted).Scan(&claimed); err != nil {
		return fmt.Errorf("check first-import profile stats ownership: %w", err)
	}
	if claimed {
		return ErrContactCrawlImportDeferred
	}
	for _, pubkey := range impacted {
		if err := importer.rebuildClaimedProfileStatsPubkey(ctx, pubkey); err != nil {
			if errors.Is(err, errProfileStatsLockBusy) {
				return ErrContactCrawlImportDeferred
			}
			return fmt.Errorf("derive first-import profile stats: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, `DELETE FROM pending_profile_stats_recomputes WHERE pubkey = ANY($1::text[])`, impacted); err != nil {
		return fmt.Errorf("settle first-import profile stats: %w", err)
	}
	// A covered event or incompatible projector version cannot silently
	// commit an accepted raw list without its graph projection.
	var projected bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM replaceable_state WHERE pubkey = $1 AND kind = 3 AND d_tag = '' AND event_id = $2)
		   AND EXISTS (SELECT 1 FROM contact_lists_latest WHERE pubkey = $1 AND event_id = $2)
		   AND (SELECT count(*) FROM follower_edges WHERE follower_pubkey = $1 AND source_event_id = $2) = $3
	`, event.Pubkey, event.ID, len(targets)).Scan(&projected); err != nil {
		return fmt.Errorf("check first-import projection: %w", err)
	}
	if !projected {
		return ErrContactCrawlImportDeferred
	}
	return nil
}
