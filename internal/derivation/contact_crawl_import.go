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
	plan ContactCrawlProfileStatsPlan,
) error {
	return h.deriveBoundedCrawlContactListTx(ctx, tx, event, tags, plan, true)
}

// DeriveContactCrawlRefreshTx keeps ordinary transition semantics and uses
// the strictly bounded refresh rebuild plan captured before acceptance.
func (h *Handlers) DeriveContactCrawlRefreshTx(ctx context.Context, tx pgx.Tx, event model.Event, tags [][]string, plan ContactCrawlProfileStatsPlan) error {
	return h.deriveBoundedCrawlContactListTx(ctx, tx, event, tags, plan, false)
}

func (h *Handlers) deriveBoundedCrawlContactListTx(
	ctx context.Context,
	tx pgx.Tx,
	event model.Event,
	tags [][]string,
	plan ContactCrawlProfileStatsPlan,
	firstImport bool,
) error {
	if h == nil || h.pool == nil || tx == nil || event.Kind != 3 {
		return fmt.Errorf("contact crawl derivation is unavailable")
	}
	importer := *h
	importer.pool, importer.crawlAdmission, importer.firstImport, importer.crawlRebuild = tx, true, firstImport, plan.rebuild
	targets := contactlist.Targets(event.Pubkey, tags)

	// Reuse the canonical tags across the existing projections. This bundle
	// runs entirely inside the transaction that inserted the signed event.
	// References to other events still load their tags normally.
	canonicalTags, err := loadEventTags(ctx, tx, event.ID)
	if err != nil {
		return err
	}
	projectCtx := context.WithValue(ctx, projectedEventTagsKey{}, projectedEventTags{
		eventID: event.ID,
		tags:    canonicalTags,
	})
	if err := importer.DeriveEventBundle(projectCtx, event.ID); err != nil {
		return err
	}
	// Recheck immediately about each bounded rebuild. Standard graph writers
	// share the held stripes. Ordinary content and engagement may commit
	// between statements, so reject growth beyond the envelope before commit.
	remaining := crawlImportMaxTotalInputRows
	for _, pubkey := range plan.rebuild {
		allowance := min(remaining, crawlImportMaxProfileInputRows)
		before, err := checkContactCrawlProfileInput(ctx, tx, pubkey, event.ID, allowance)
		if err != nil {
			return err
		}
		if err := importer.rebuildClaimedProfileStatsPubkey(ctx, pubkey); err != nil {
			if errors.Is(err, errProfileStatsLockBusy) {
				return ErrContactCrawlImportDeferred
			}
			return fmt.Errorf("derive first-import profile stats: %w", err)
		}
		after, err := checkContactCrawlProfileInput(ctx, tx, pubkey, event.ID, allowance)
		if err != nil {
			return err
		}
		remaining -= max(before, after)
	}
	if len(plan.rebuild) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM pending_profile_stats_recomputes WHERE pubkey = ANY($1::text[])`, plan.rebuild); err != nil {
			return fmt.Errorf("settle first-import profile stats: %w", err)
		}
	}
	// The ordinary projection applied the deltas. Confirm a baseline is
	// still usable in this transaction, preserving existing dirty work.
	missing, err := missingCrawlBaselines(ctx, tx, plan.incremental, event.Pubkey, len(targets))
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		return ErrContactCrawlHistoryBudget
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
