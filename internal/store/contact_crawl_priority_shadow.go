package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	crawlShadowMaxSlots     = 32
	crawlShadowWindowFactor = 8
)

// ContactCrawlPriorityShadow contains only aggregate observations. No crawl
// claims, graph writes, trust votes or per-account decisions leave this read.
type ContactCrawlPriorityShadow struct {
	PublishedAt   *time.Time
	Candidates    int
	OldestSlots   int
	Changed       int
	PrioritySlots int
	Applied       int
	Fallback      bool
}

type discoveryPriorityPlan struct {
	runID   *int64
	authors []string
	summary ContactCrawlPriorityShadow
}

type crawlPriorityCandidate struct {
	Pubkey      string
	Rank        *int64
	GenuineHops *int
	Support     int
	Moderated   bool
}

// CompareContactCrawlDiscovery replays the ordinary oldest-due discovery
// prefix alongside a priority policy in one read snapshot, without claiming.
func (s *PostgresStore) CompareContactCrawlDiscovery(ctx context.Context, slots int) (ContactCrawlPriorityShadow, error) {
	plan, err := s.planContactCrawlDiscovery(ctx, slots)
	return plan.summary, err
}

func (s *PostgresStore) planContactCrawlDiscovery(ctx context.Context, slots int) (discoveryPriorityPlan, error) {
	if s == nil || s.pool == nil || slots <= 0 {
		return discoveryPriorityPlan{}, fmt.Errorf("contact crawl discovery priority is unavailable")
	}
	slots = min(slots, crawlShadowMaxSlots)
	ctx, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()

	rows, err := s.pool.Query(ctx, `
		WITH publication AS MATERIALIZED (
			SELECT r.id, r.finished_at
			FROM (SELECT run_id FROM trust_scores_global ORDER BY rank LIMIT 1) head
			JOIN trust_runs r ON r.id = head.run_id
			WHERE r.status = 'succeeded' AND r.finished_at >= now() - interval '3 hours'
		), queue_window AS MATERIALIZED (
			SELECT pubkey, next_eligible_at, hop, lease_until, last_fetched_at, last_error, lease_token
			FROM contact_list_crawl
			WHERE next_eligible_at <= now()
			ORDER BY next_eligible_at, hop, pubkey
			LIMIT $1
		), due AS (
			SELECT pubkey, next_eligible_at, hop
			FROM queue_window
			WHERE (lease_until IS NULL OR lease_until <= now())
			  AND last_fetched_at IS NULL AND last_error IS NULL AND lease_token IS NULL
		)
		SELECT d.pubkey, p.id, p.finished_at, score.rank, snapshot.genuine_min_hops,
		       EXISTS (SELECT 1 FROM spam_accounts WHERE pubkey = d.pubkey),
		       COALESCE(support.reputable, 0)
		FROM due d
		LEFT JOIN publication p ON true
		LEFT JOIN trust_scores_global score ON score.pubkey = d.pubkey AND score.run_id = p.id
		LEFT JOIN trust_graph_snapshot snapshot ON snapshot.pubkey = d.pubkey AND snapshot.source_run_id = p.id
		LEFT JOIN LATERAL (
			SELECT count(*)::integer AS reputable
			FROM (
				SELECT follower_pubkey
				FROM follower_edges
				WHERE followed_pubkey = d.pubkey AND follower_pubkey <> d.pubkey
				ORDER BY contact_list_created_at DESC, source_event_id DESC, follower_pubkey
				LIMIT 8
			) sampled
			JOIN trust_graph_snapshot source ON source.pubkey = sampled.follower_pubkey
			    AND source.source_run_id = p.id AND source.genuine_min_hops IS NOT NULL
			JOIN trust_scores_global voter ON voter.pubkey = sampled.follower_pubkey AND voter.run_id = p.id
			WHERE score.rank IS NOT NULL AND snapshot.genuine_min_hops IS NOT NULL
			  AND NOT EXISTS (SELECT 1 FROM spam_accounts WHERE pubkey = sampled.follower_pubkey)
		) support ON true
		ORDER BY d.next_eligible_at, d.hop, d.pubkey
	`, slots*crawlShadowWindowFactor)
	if err != nil {
		return discoveryPriorityPlan{}, fmt.Errorf("sample contact crawl discovery: %w", err)
	}
	defer rows.Close()

	var plan discoveryPriorityPlan
	var published *time.Time
	candidates := make([]crawlPriorityCandidate, 0, slots*crawlShadowWindowFactor)
	for rows.Next() {
		var c crawlPriorityCandidate
		if err := rows.Scan(&c.Pubkey, &plan.runID, &published, &c.Rank, &c.GenuineHops, &c.Moderated, &c.Support); err != nil {
			return discoveryPriorityPlan{}, fmt.Errorf("read contact crawl discovery sample: %w", err)
		}
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		return discoveryPriorityPlan{}, fmt.Errorf("read contact crawl discovery sample: %w", err)
	}
	plan.summary, plan.authors = compareCrawlPriority(candidates, slots)
	plan.summary.PublishedAt = published
	return plan, nil
}

func compareCrawlPriority(candidates []crawlPriorityCandidate, slots int) (ContactCrawlPriorityShadow, []string) {
	slots = min(max(slots, 0), len(candidates))
	oldest := (slots + 1) / 2
	result := ContactCrawlPriorityShadow{Candidates: len(candidates), OldestSlots: oldest}
	if oldest == slots {
		return result, nil
	}
	// Always preserve at least half the actual oldest-due slots, even
	// when all known reputation is clustered in a single community.
	priority := make([]int, 0, len(candidates)-oldest)
	for i, c := range candidates {
		if i >= oldest && c.Rank != nil && c.GenuineHops != nil && !c.Moderated {
			priority = append(priority, i)
		}
	}
	slices.SortStableFunc(priority, func(i, j int) int {
		a, b := candidates[i], candidates[j]
		if a.Support != b.Support {
			return b.Support - a.Support
		}
		if *a.GenuineHops != *b.GenuineHops {
			return *a.GenuineHops - *b.GenuineHops
		}
		switch {
		case *a.Rank < *b.Rank:
			return -1
		case *a.Rank > *b.Rank:
			return 1
		default:
			return 0
		}
	})
	result.PrioritySlots = min(len(priority), slots-oldest)
	authors := make([]string, 0, result.PrioritySlots)
	for _, chosen := range priority[:result.PrioritySlots] {
		authors = append(authors, candidates[chosen].Pubkey)
		if chosen >= slots {
			result.Changed++
		}
	}
	return result, authors
}

var errCrawlPriorityProbe = errors.New("contact crawl reputation claim probe failed")

// ClaimContactListCrawlWithReputation applies the optional choice only inside
// the discovery quota. Its read and locking claim are bounded independently.
func (s *PostgresStore) ClaimContactListCrawlWithReputation(ctx context.Context, limit int, lease time.Duration) ([]ContactListCrawlEntry, ContactCrawlPriorityShadow, error) {
	slots := limit / 3
	if slots <= 1 || lease <= 0 {
		claims, err := s.ClaimContactListCrawl(ctx, limit, lease)
		return claims, ContactCrawlPriorityShadow{}, err
	}
	plan, err := s.planContactCrawlDiscovery(ctx, slots)
	if err != nil || len(plan.authors) == 0 {
		plan.summary.Fallback = true
		claims, err := s.ClaimContactListCrawl(ctx, limit, lease)
		return claims, plan.summary, err
	}
	claims, err := s.claimContactListCrawl(ctx, limit, lease, &plan)
	if errors.Is(err, errCrawlPriorityProbe) {
		// The priority probe fails before commit and the claim transaction
		// rolls back. Retry the ordinary scheduler in a new transaction.
		plan.summary.Applied = 0
		plan.summary.Fallback = true
		claims, err = s.ClaimContactListCrawl(ctx, limit, lease)
	}
	return claims, plan.summary, err
}

func claimPriorityDiscoveryLane(ctx context.Context, tx pgx.Tx, predicate string, quota int, lease time.Duration, plan *discoveryPriorityPlan) ([]ContactListCrawlEntry, error) {
	oldest, err := claimCrawlLane(ctx, tx, predicate, "discovery", (quota+1)/2, lease)
	if err != nil {
		return nil, err
	}
	prioritySlots := min(quota-len(oldest), len(oldest), len(plan.authors))
	if prioritySlots > 0 {
		priority, err := claimCurrentCrawlReputation(ctx, tx, prioritySlots, lease, plan)
		if err != nil {
			return nil, err
		}
		plan.summary.Applied = len(priority)
		plan.summary.Fallback = len(priority) < prioritySlots
		oldest = append(oldest, priority...)
	}
	if len(oldest) < quota {
		remainder, err := claimCrawlLane(ctx, tx, predicate, "discovery", quota-len(oldest), lease)
		if err != nil {
			return nil, err
		}
		oldest = append(oldest, remainder...)
	}
	return oldest, nil
}

func claimCurrentCrawlReputation(ctx context.Context, tx pgx.Tx, slots int, lease time.Duration, plan *discoveryPriorityPlan) ([]ContactListCrawlEntry, error) {
	ctx, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()
	rows, err := tx.Query(ctx, `
		WITH publication AS MATERIALIZED (
			SELECT r.id
			FROM (SELECT run_id FROM trust_scores_global ORDER BY rank LIMIT 1) head
			JOIN trust_runs r ON r.id=head.run_id
			WHERE r.id=$2 AND r.status='succeeded' AND r.finished_at>=statement_timestamp()-interval '3 hours'
		), picked AS MATERIALIZED (
			SELECT q.pubkey, candidate.ordinality
			FROM unnest($1::text[]) WITH ORDINALITY AS candidate(pubkey, ordinality)
			JOIN contact_list_crawl q ON q.pubkey=candidate.pubkey
			JOIN trust_scores_global score ON score.pubkey=q.pubkey
			JOIN publication p ON p.id=score.run_id
			JOIN trust_graph_snapshot g ON g.pubkey=q.pubkey AND g.source_run_id=p.id
			WHERE q.next_eligible_at<=now() AND q.lease_token IS NULL
			  AND (q.lease_until IS NULL OR q.lease_until<=now())
			  AND q.last_fetched_at IS NULL AND q.last_error IS NULL AND g.genuine_min_hops IS NOT NULL
			  AND NOT EXISTS (SELECT 1 FROM spam_accounts sa WHERE sa.pubkey=q.pubkey)
			ORDER BY candidate.ordinality LIMIT $3 FOR UPDATE OF q SKIP LOCKED
		), claimed AS (
			UPDATE contact_list_crawl q
			SET lease_token=gen_random_uuid(), lease_until=now()+make_interval(secs => $4),
			    attempts=q.attempts+1, updated_at=now()
			FROM picked p WHERE q.pubkey=p.pubkey
			RETURNING q.pubkey,q.hop,q.lease_token::text
		)
		SELECT c.* FROM claimed c JOIN picked p USING(pubkey) ORDER BY p.ordinality
	`, plan.authors, plan.runID, slots, lease.Seconds())
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errCrawlPriorityProbe, err)
	}
	claims, err := readContactCrawlClaims(rows, "discovery")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errCrawlPriorityProbe, err)
	}
	return claims, nil
}
