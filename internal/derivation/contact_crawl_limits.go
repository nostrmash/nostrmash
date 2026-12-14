package derivation

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/model"
)

// These are ceilings for the offline recovery candidate. The existing worker
// remains responsible for regular ingestion and high-degree rebuilds.
const (
	crawlImportMaxProfileInputRows = 256
	crawlImportMaxTotalInputRows   = 2048
)

var ErrContactCrawlHistoryBudget = errors.New("profile history exceeds the contact crawl recovery budget")

// ContactCrawlProfileStatsPlan is used only within the locked admission
// transaction. Rebuilds consume the strict shared history allowance.
// Incremental profiles reuse an existing public counter baseline.
type ContactCrawlProfileStatsPlan struct {
	rebuild     []string
	incremental []string
}

// CheckContactCrawlFirstImportTx acquires graph stripes and plans the
// bounded profile work before canonical writes.
func (h *Handlers) CheckContactCrawlFirstImportTx(ctx context.Context, tx pgx.Tx, event model.Event, tags [][]string) (ContactCrawlProfileStatsPlan, error) {
	var plan ContactCrawlProfileStatsPlan
	if h == nil || h.pool == nil || tx == nil || event.Kind != 3 {
		return plan, fmt.Errorf("contact crawl derivation is unavailable")
	}
	if !h.incrementalProfilePublicStats || !h.incrementalProfileDiscoveryStats || !h.incrementalAuthorActivityDaily {
		return plan, fmt.Errorf("contact crawl recovery requires incremental worker projections")
	}
	targets := contactlist.Targets(event.Pubkey, tags)
	impacted := contactListImpactedPubkeys(event.Pubkey, nil, targets)
	if err := lockFollowerStatsTargets(ctx, tx, impacted); err != nil {
		return plan, err
	}
	importer := *h
	importer.pool, importer.firstImport, importer.crawlAdmission = tx, true, true
	if err := importer.RepairUnresolvedReferences(ctx, event.ID); err != nil {
		return plan, err
	}
	remaining := crawlImportMaxTotalInputRows - len(targets)*2 - 1
	for _, pubkey := range impacted {
		ready, err := contactCrawlIncrementalBaseline(ctx, tx, pubkey, event.Pubkey, 0)
		if err != nil {
			return plan, err
		}
		if ready {
			plan.incremental = append(plan.incremental, pubkey)
			continue
		}

		allowance := min(remaining, crawlImportMaxProfileInputRows-1)
		if pubkey == event.Pubkey {
			allowance -= len(targets)
		}
		total, err := checkContactCrawlProfileInput(ctx, tx, pubkey, event.ID, allowance)
		if err != nil {
			return plan, err
		}
		remaining -= total
		plan.rebuild = append(plan.rebuild, pubkey)
	}
	return plan, nil
}

// CheckContactCrawlRefreshTx acquires graph stripes and checks profile
// inputs before a bounded refresh. Refresh uses the strict history allowance
// for every affected profile.
func (h *Handlers) CheckContactCrawlRefreshTx(ctx context.Context, tx pgx.Tx, event model.Event, tags [][]string, previous []string) (ContactCrawlProfileStatsPlan, error) {
	var plan ContactCrawlProfileStatsPlan
	if h == nil || h.pool == nil || tx == nil || event.Kind != 3 {
		return plan, fmt.Errorf("contact crawl derivation is unavailable")
	}
	if !h.incrementalProfilePublicStats || !h.incrementalProfileDiscoveryStats || !h.incrementalAuthorActivityDaily {
		return plan, fmt.Errorf("contact crawl recovery requires incremental worker projections")
	}
	targets := contactlist.Targets(event.Pubkey, tags)
	impacted := contactListImpactedPubkeys(event.Pubkey, previous, targets)
	if err := lockFollowerStatsTargets(ctx, tx, impacted); err != nil {
		return plan, err
	}
	importer := *h
	importer.pool, importer.crawlAdmission = tx, true
	if err := importer.RepairUnresolvedReferences(ctx, event.ID); err != nil {
		return plan, err
	}
	if previous != nil {
		// A legacy gain without event provenance can be picked up by
		// the Primal path. Defer that timestamp instead of expanding
		// the signed refresh's bounded notification work.
		var oldGains bool
		err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM follower_gain_events
				WHERE follower_pubkey = $1 AND gained_at = $2)
		`, event.Pubkey, event.CreatedAt).Scan(&oldGains)
		if err != nil {
			return plan, fmt.Errorf("check crawl refresh notification inputs: %w", err)
		}
		if oldGains {
			return plan, ErrContactCrawlHistoryBudget
		}
	}
	remaining := crawlImportMaxTotalInputRows - len(targets)*2 - 1
	for _, pubkey := range impacted {
		allowance := min(remaining, crawlImportMaxProfileInputRows-1)
		if pubkey == event.Pubkey {
			allowance -= len(targets)
		}
		total, err := checkContactCrawlProfileInput(ctx, tx, pubkey, event.ID, allowance)
		if err != nil {
			return plan, err
		}
		remaining -= total
		plan.rebuild = append(plan.rebuild, pubkey)
	}
	return plan, nil
}

// A large profile's existing counters are an incremental starting point,
// not a new verification of its full follower set. Refuse known invalid or
// pending baselines. Only the signing author's following count is affected.
func contactCrawlIncrementalBaseline(ctx context.Context, tx pgx.Tx, pubkey, author string, authorFollowing int) (bool, error) {
	var ready bool
	err := tx.QueryRow(ctx, `
		SELECT EXISTS (
		    SELECT FROM profile_public_stats s
		    WHERE s.pubkey = $1 AND s.derivation_version = $4
		      AND s.follower_count >= 0 AND s.following_count >= 0
		      AND s.trusted_follower_count BETWEEN 0 AND s.follower_count
		      AND (s.follower_count > 0) = EXISTS (
		          SELECT FROM follower_edges WHERE followed_pubkey = $1
		      )
		      AND ($1 <> $2 OR s.following_count = $3)
		      AND NOT EXISTS (
		          SELECT FROM pending_profile_stats_recomputes WHERE pubkey = $1
		            AND (requires_public_stats OR claim_token IS NOT NULL)
		      )
		)
	`, pubkey, author, authorFollowing, ProfilePublicStatsVersion).Scan(&ready)
	if err != nil {
		return false, fmt.Errorf("check first-import incremental profile baseline: %w", err)
	}
	return ready, nil
}

func checkContactCrawlProfileInput(ctx context.Context, tx pgx.Tx, pubkey, stagedID string, allowance int) (int, error) {
	if allowance < 0 {
		return 0, ErrContactCrawlHistoryBudget
	}
	var total int
	var legacyBaseline, claimed bool
	err := tx.QueryRow(ctx, crawlProfileInputBudgetSQL, pubkey, allowance+1, stagedID).Scan(&total, &legacyBaseline, &claimed)
	if err != nil {
		return 0, fmt.Errorf("measure contact crawl profile inputs: %w", err)
	}
	if total > allowance || legacyBaseline {
		return 0, ErrContactCrawlHistoryBudget
	}
	if claimed {
		return 0, ErrContactCrawlImportDeferred
	}
	return total, nil
}

// These slices match the directions used by the profile baseline, weighted
// discovery, indexed-activity windows and full graph stats recompute. The
// outer LIMIT bounds the combined enumerated inputs for an author. Simple
// equality predicates use existing author/target indexes and avoid filtering
// bad/old rows away before the sentinel.
const crawlProfileInputBudgetSQL = `
	WITH bounded AS MATERIALIZED (
	    SELECT 1 FROM (
	        SELECT 1 FROM events WHERE pubkey = $1
	        UNION ALL SELECT 1 FROM follower_edges WHERE followed_pubkey = $1
	        UNION ALL SELECT 1 FROM follower_edges WHERE follower_pubkey = $1
	        UNION ALL SELECT 1 FROM follower_gain_events WHERE followed_pubkey = $1
	        UNION ALL SELECT 1 FROM reply_count_contributions WHERE target_pubkey = $1
	        UNION ALL SELECT 1 FROM reply_count_contributions WHERE source_pubkey = $1
	        UNION ALL SELECT 1 FROM reaction_events WHERE target_pubkey = $1
	        UNION ALL SELECT 1 FROM reaction_events WHERE reactor_pubkey = $1
	        UNION ALL SELECT 1 FROM repost_events WHERE target_pubkey = $1
	        UNION ALL SELECT 1 FROM repost_events WHERE reposter_pubkey = $1
	        UNION ALL SELECT 1 FROM zap_receipts WHERE receiver_pubkey = $1
	        UNION ALL SELECT 1 FROM zap_receipts WHERE sender_pubkey = $1
	        UNION ALL SELECT 1 FROM note_discovery_stats WHERE author_pubkey = $1
	        UNION ALL SELECT 1 FROM author_hourly_activity WHERE pubkey = $1
	    ) inputs LIMIT $2
	)
	SELECT (SELECT count(*)::int FROM bounded),
	       EXISTS (SELECT 1 FROM events WHERE pubkey = $1 AND id <> $3)
	           AND NOT EXISTS (SELECT 1 FROM profile_public_stats WHERE pubkey = $1),
	       EXISTS (SELECT 1 FROM pending_profile_stats_recomputes WHERE pubkey = $1 AND claim_token IS NOT NULL)
`
