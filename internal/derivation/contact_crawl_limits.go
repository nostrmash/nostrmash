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
	Repair      string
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
	return planCrawlProfileStats(ctx, tx, event, impacted, 0, len(targets))
}

// CheckContactCrawlRefreshTx acquires graph stripes and checks profile
// inputs before a bounded refresh. Reuse an existing verified counter baseline
// when normal edge deltas suffice. Only actual rebuilds use history allowance.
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
	return planCrawlProfileStats(ctx, tx, event, impacted, len(previous), len(targets))
}

func planCrawlProfileStats(ctx context.Context, tx pgx.Tx, event model.Event, impacted []string, oldFollowing, newFollowing int) (ContactCrawlProfileStatsPlan, error) {
	var plan ContactCrawlProfileStatsPlan
	// A brand-new profile has no history to rebuild. Under the graph
	// stripe locks use the same indexed input predicates as the full
	// preflight to establish a zero baseline. Don't overwrite a competing
	// writer, a legacy profile or a pending repair. These rows roll back
	// with the event if any subsequent guard refuses the transaction.
	if _, err := tx.Exec(ctx, `
       INSERT INTO profile_public_stats(pubkey,derivation_version)
       SELECT k,$2 FROM unnest($1::text[]) k
       WHERE NOT EXISTS(SELECT FROM profile_public_stats WHERE pubkey=k)
         AND NOT EXISTS(SELECT FROM pending_profile_stats_recomputes WHERE pubkey=k)
         AND NOT EXISTS(`+crawlProfileHistorySQL+`)
       ORDER BY k COLLATE "C" ON CONFLICT(pubkey) DO NOTHING`, impacted, ProfilePublicStatsVersion); err != nil {
		return plan, fmt.Errorf("initialize empty counter baselines: %w", err)
	}
	missing, err := missingCrawlBaselines(ctx, tx, impacted, event.Pubkey, oldFollowing)
	if err != nil {
		return plan, err
	}
	remaining := crawlImportMaxTotalInputRows
	for _, pubkey := range impacted {
		if !missing[pubkey] {
			plan.incremental = append(plan.incremental, pubkey)
			continue
		}
		allowance := min(remaining, crawlImportMaxProfileInputRows-1)
		if pubkey == event.Pubkey {
			allowance -= newFollowing
		}
		total, err := checkContactCrawlProfileInput(ctx, tx, pubkey, event.ID, allowance)
		if err != nil {
			if errors.Is(err, ErrContactCrawlHistoryBudget) {
				plan.Repair = pubkey
			}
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
func missingCrawlBaselines(ctx context.Context, tx pgx.Tx, keys []string, author string, following int) (map[string]bool, error) {
	rows, err := queryStringColumnTx(ctx, tx, `SELECT k FROM unnest($1::text[]) k WHERE NOT EXISTS (
		    SELECT FROM profile_public_stats s
		    WHERE s.pubkey = k AND s.derivation_version = $4
		      AND s.follower_count >= 0 AND s.following_count >= 0
		      AND s.trusted_follower_count BETWEEN 0 AND s.follower_count
		      AND (s.follower_count > 0) = EXISTS (
		          SELECT FROM follower_edges WHERE followed_pubkey = k
		      )
		      AND (k <> $2 OR s.following_count = $3)
		      AND NOT EXISTS (
		          SELECT FROM pending_profile_stats_recomputes WHERE pubkey = k
		            AND (requires_public_stats OR claim_token IS NOT NULL)
		      )
		)
	`, keys, author, following, ProfilePublicStatsVersion)
	if err != nil {
		return nil, fmt.Errorf("check crawl counter baselines: %w", err)
	}
	missing := make(map[string]bool, len(rows))
	for _, key := range rows {
		missing[key] = true
	}
	return missing, nil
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
        SELECT * FROM (SELECT $1::text k) key_input CROSS JOIN LATERAL (
	    SELECT 1 FROM (
	        ` + crawlProfileHistorySQL + `) inputs LIMIT $2) probe
	)
	SELECT (SELECT count(*)::int FROM bounded),
	       EXISTS (SELECT 1 FROM events WHERE pubkey = $1 AND id <> $3)
	           AND NOT EXISTS (SELECT 1 FROM profile_public_stats WHERE pubkey = $1),
	       EXISTS (SELECT 1 FROM pending_profile_stats_recomputes WHERE pubkey = $1 AND claim_token IS NOT NULL)
`

const crawlProfileHistorySQL = `SELECT 1 FROM events WHERE pubkey = k
	        UNION ALL SELECT 1 FROM follower_edges WHERE followed_pubkey = k
	        UNION ALL SELECT 1 FROM follower_edges WHERE follower_pubkey = k
	        UNION ALL SELECT 1 FROM follower_gain_events WHERE followed_pubkey = k
	        UNION ALL SELECT 1 FROM reply_count_contributions WHERE target_pubkey = k
	        UNION ALL SELECT 1 FROM reply_count_contributions WHERE source_pubkey = k
	        UNION ALL SELECT 1 FROM reaction_events WHERE target_pubkey = k
	        UNION ALL SELECT 1 FROM reaction_events WHERE reactor_pubkey = k
	        UNION ALL SELECT 1 FROM repost_events WHERE target_pubkey = k
	        UNION ALL SELECT 1 FROM repost_events WHERE reposter_pubkey = k
	        UNION ALL SELECT 1 FROM zap_receipts WHERE receiver_pubkey = k
	        UNION ALL SELECT 1 FROM zap_receipts WHERE sender_pubkey = k
	        UNION ALL SELECT 1 FROM note_discovery_stats WHERE author_pubkey = k
	        UNION ALL SELECT 1 FROM author_hourly_activity WHERE pubkey = k`
