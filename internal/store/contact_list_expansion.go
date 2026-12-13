package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// AdvanceContactListExpansion takes one bounded slice using the projected
// winner's outgoing edge index. Capacity, cursor, and admissions commit
// together. The scan cursor rotates over the resident rows even when the
// current source has no room, so a large list cannot monopolize expansion.
func (s *PostgresStore) AdvanceContactListExpansion(ctx context.Context, maxHops, cap int) (int, error) {
	if cap <= 0 || maxHops <= 0 {
		return 0, nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	resident, err := lockCrawlCapacity(ctx, tx)
	if err != nil {
		return 0, err
	}
	source, err := selectExpansionCandidate(ctx, tx, maxHops)
	if err != nil {
		return 0, err
	}
	inserted, removed := 0, 0
	if source.pubkey != "" {
		inserted, removed, err = expandCrawlSource(ctx, tx, source, maxHops, max(0, cap-resident))
		if err != nil {
			return 0, err
		}
	}
	if err := setCrawlResidentCount(ctx, tx, resident+inserted-removed); err != nil {
		return 0, err
	}
	return inserted, tx.Commit(ctx)
}

type crawlExpansionSource struct {
	pubkey string
}

func selectExpansionCandidate(ctx context.Context, tx pgx.Tx, maxHops int) (crawlExpansionSource, error) {
	var source crawlExpansionSource
	err := tx.QueryRow(ctx, `
		WITH candidate_window AS MATERIALIZED (
			SELECT q.pubkey, q.hop, q.expansion_done, q.expansion_event_id, q.expansion_max_hops
			FROM contact_list_crawl_cursor c
			JOIN LATERAL (
				SELECT pubkey, hop, expansion_done, expansion_event_id, expansion_max_hops
				FROM contact_list_crawl WHERE pubkey > c.expansion_scan_after
				ORDER BY pubkey LIMIT 256
			) q ON true WHERE c.id = 1
		), picked AS (
			SELECT * FROM candidate_window WHERE expansion_event_id IS NOT NULL AND hop < $1
			  AND (NOT expansion_done OR expansion_max_hops IS DISTINCT FROM $1)
			ORDER BY pubkey LIMIT 1
		), advanced AS (
			UPDATE contact_list_crawl_cursor
			SET expansion_scan_after = COALESCE((SELECT pubkey FROM picked), (SELECT max(pubkey) FROM candidate_window), '')
			WHERE id = 1 RETURNING id
		)
		SELECT pubkey FROM picked, advanced
	`, maxHops).Scan(&source.pubkey)
	if errors.Is(err, pgx.ErrNoRows) {
		return crawlExpansionSource{}, nil
	}
	return source, err
}

func expandCrawlSource(ctx context.Context, tx pgx.Tx, source crawlExpansionSource, maxHops, room int) (int, int, error) {
	// Lock order is scheduler cursor, kind-3 coordinate, then queue rows.
	// The canonical and projection writers share the coordinate lock.
	if _, err := tx.Exec(ctx, `SELECT relay_intel_lock_coordinate($1, 3, '')`, source.pubkey); err != nil {
		return 0, 0, err
	}
	var expected, after string
	var policy int
	var hop int
	err := tx.QueryRow(ctx, `
		SELECT expansion_event_id, expansion_after, expansion_max_hops, hop
		FROM contact_list_crawl WHERE pubkey = $1 AND (NOT expansion_done OR expansion_max_hops IS DISTINCT FROM $2)
		FOR UPDATE
	`, source.pubkey, maxHops).Scan(&expected, &after, &policy, &hop)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, nil
	}
	if err != nil || maxHops <= hop {
		return 0, 0, err
	}
	if policy != maxHops {
		after = ""
	}
	disposition, err := checkContactCrawlWinner(ctx, tx, source.pubkey, expected)
	if err != nil {
		return 0, 0, err
	}
	if disposition != "current" {
		if disposition == "projection_pending" || disposition == "verification_over_budget" {
			return 0, 0, nil
		}
		// A later checked winner opens a new pass.
		_, err = tx.Exec(ctx, `
			UPDATE contact_list_crawl
			SET expansion_done = TRUE, expansion_event_id = NULL, next_eligible_at = LEAST(next_eligible_at, now())
			WHERE pubkey = $1 AND expansion_event_id = $2
		`, source.pubkey, expected)
		return 0, 0, err
	}
	const sliceSize = 16
	rows, err := tx.Query(ctx, `
		SELECT followed_pubkey
		FROM follower_edges
		WHERE follower_pubkey = $1 AND followed_pubkey > $2 AND source_event_id = $3
		ORDER BY followed_pubkey LIMIT $4
	`, source.pubkey, after, expected, sliceSize+1)
	if err != nil {
		return 0, 0, err
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, 0, err
	}
	hasMore := len(keys) > sliceSize
	keys = keys[:min(len(keys), sliceSize)]
	inserted, considered, err := enqueueCrawlTargets(ctx, tx, keys, hop+1, room)
	if err != nil {
		return 0, 0, err
	}
	removed := 0
	if considered < len(keys) && room <= inserted {
		removed, err = recycleCrawlResidents(ctx, tx, source.pubkey, keys, min(4, len(keys)-considered))
		if err != nil {
			return 0, 0, err
		}
		if removed > 0 {
			more, moved, err := enqueueCrawlTargets(ctx, tx, keys[considered:], hop+1, removed)
			if err != nil {
				return 0, 0, err
			}
			inserted += more
			considered += moved
		}
	}
	if considered > 0 {
		after = keys[considered-1]
	}
	_, err = tx.Exec(ctx, `
		UPDATE contact_list_crawl
		SET expansion_after = $3, expansion_done = $4, expansion_max_hops = $5
		WHERE pubkey = $1 AND expansion_event_id = $2
	`, source.pubkey, expected, after, !hasMore && considered == len(keys), maxHops)
	return inserted, removed, err
}

// Cold completed residents can yield an admission slot to an expanding
// parent. A locally known list remains intact and its author can re-enter
// through the bounded refresh seed window. Protect recent work and deferred
// expansions. Recycling occurs only when an actual suffix is blocked.
func recycleCrawlResidents(ctx context.Context, tx pgx.Tx, source string, candidates []string, limit int) (int, error) {
	tag, err := tx.Exec(ctx, `
		WITH cold AS (
			SELECT pubkey FROM contact_list_crawl q
			WHERE q.last_complete_at < now() - interval '1 day'
			  AND q.expansion_done
			  AND (q.lease_until IS NULL OR q.lease_until <= now())
			  AND q.pubkey <> $1 AND q.pubkey <> ALL($2::text[])
			  AND NOT EXISTS (SELECT 1 FROM trust_seeds ts WHERE ts.pubkey = q.pubkey AND ts.is_active)
			ORDER BY q.next_eligible_at, q.hop DESC, q.pubkey
			LIMIT $3 FOR UPDATE SKIP LOCKED
		)
		DELETE FROM contact_list_crawl q USING cold c WHERE q.pubkey = c.pubkey
	`, source, candidates, limit)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}
