package store

import (
	"context"
	"fmt"
	"slices"
	"time"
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
}

type crawlPriorityCandidate struct {
	Rank        *int64
	GenuineHops *int
	Support     int
	Moderated   bool
}

// CompareContactCrawlDiscovery replays the ordinary oldest-due discovery
// prefix alongside a priority policy in one read snapshot. The application
// continues dispatching only the existing scheduler's claims.
func (s *PostgresStore) CompareContactCrawlDiscovery(ctx context.Context, slots int) (ContactCrawlPriorityShadow, error) {
	if s == nil || s.pool == nil || slots <= 0 {
		return ContactCrawlPriorityShadow{}, fmt.Errorf("contact crawl discovery shadow is unavailable")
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
		), due AS MATERIALIZED (
			SELECT pubkey, next_eligible_at, hop
			FROM contact_list_crawl
			WHERE next_eligible_at <= now() AND (lease_until IS NULL OR lease_until <= now())
			  AND last_fetched_at IS NULL
			  AND last_error IS NULL AND lease_token IS NULL
			ORDER BY next_eligible_at, hop, pubkey
			LIMIT $1
		)
		SELECT p.finished_at, score.rank, snapshot.genuine_min_hops,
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
				ORDER BY contact_list_created_at DESC, follower_pubkey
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
		return ContactCrawlPriorityShadow{}, fmt.Errorf("sample contact crawl discovery: %w", err)
	}
	defer rows.Close()

	var published *time.Time
	candidates := make([]crawlPriorityCandidate, 0, slots*crawlShadowWindowFactor)
	for rows.Next() {
		var c crawlPriorityCandidate
		if err := rows.Scan(&published, &c.Rank, &c.GenuineHops, &c.Moderated, &c.Support); err != nil {
			return ContactCrawlPriorityShadow{}, fmt.Errorf("read contact crawl discovery sample: %w", err)
		}
		candidates = append(candidates, c)
	}
	if err := rows.Err(); err != nil {
		return ContactCrawlPriorityShadow{}, fmt.Errorf("read contact crawl discovery sample: %w", err)
	}
	result := compareCrawlPriority(candidates, slots)
	result.PublishedAt = published
	return result, nil
}

func compareCrawlPriority(candidates []crawlPriorityCandidate, slots int) ContactCrawlPriorityShadow {
	slots = min(max(slots, 0), len(candidates))
	oldest := (slots + 1) / 2
	result := ContactCrawlPriorityShadow{Candidates: len(candidates), OldestSlots: oldest}
	if oldest == slots {
		return result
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
	for _, chosen := range priority[:result.PrioritySlots] {
		if chosen >= slots {
			result.Changed++
		}
	}
	return result
}
