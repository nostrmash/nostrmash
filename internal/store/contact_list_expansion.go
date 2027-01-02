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
	source, err := selectExpansionCandidate(ctx, tx, maxHops, false)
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
	foundational bool
	current      *crawlPage
	pubkey       string
}

func selectExpansionCandidate(ctx context.Context, tx pgx.Tx, maxHops int, adopt bool) (crawlExpansionSource, error) {
	var source crawlExpansionSource
	window := `
		SELECT pubkey, hop, expansion_done, expansion_event_id, expansion_max_hops
		FROM contact_list_crawl WHERE pubkey > c.expansion_scan_after
		ORDER BY pubkey LIMIT 256
	`
	if adopt && maxHops == 1 {
		// In first-hop scope only active trust seeds may expand. Select
		// their rows before limiting the page so unrelated residents
		// cannot postpone seed expansion for an entire frontier scan.
		window = `
			SELECT q.pubkey, q.hop, q.expansion_done, q.expansion_event_id, q.expansion_max_hops
			FROM trust_seeds s JOIN contact_list_crawl q USING(pubkey)
			WHERE s.is_active AND s.pubkey > c.expansion_scan_after
			ORDER BY q.pubkey LIMIT 256
		`
	}
	err := tx.QueryRow(ctx, `
		WITH candidate_window AS MATERIALIZED (
			SELECT q.pubkey, q.hop, q.expansion_done, q.expansion_event_id, q.expansion_max_hops
			FROM contact_list_crawl_cursor c
			JOIN LATERAL (`+window+`) q ON true WHERE c.id = 1
		), picked AS (
            SELECT w.pubkey FROM candidate_window w
            LEFT JOIN contact_lists_latest l ON $2 AND w.pubkey=l.pubkey
            WHERE w.hop<$1 AND (
              (w.expansion_event_id IS NOT NULL AND (NOT w.expansion_done OR w.expansion_max_hops IS DISTINCT FROM $1))
              OR (l.event_id IS NOT NULL AND w.expansion_event_id IS DISTINCT FROM l.event_id))
            ORDER BY pubkey LIMIT 1
		), advanced AS (
			UPDATE contact_list_crawl_cursor
			SET expansion_scan_after = COALESCE((SELECT pubkey FROM picked), (SELECT max(pubkey) FROM candidate_window), '')
			WHERE id = 1 RETURNING id
		)
		SELECT pubkey FROM picked, advanced
	`, maxHops, adopt).Scan(&source.pubkey)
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
	if source.foundational {
		// Acquire the source coordinate before touching its lease row.
		// Old local heads open expansion, but only a newly observed live
		// winner may defer a due re-fetch. Never write last_complete_at here.
		if _, err := tx.Exec(ctx, `
          UPDATE contact_list_crawl q SET expansion_event_id=l.event_id,expansion_after='',expansion_done=false,expansion_max_hops=$2,
            next_eligible_at=CASE WHEN q.lease_token IS NULL AND e.first_seen_at>now()-interval '1 hour'
               THEN greatest(q.next_eligible_at,e.first_seen_at+interval '1 hour') ELSE q.next_eligible_at END
          FROM contact_lists_latest l JOIN replaceable_state r ON r.pubkey=l.pubkey AND r.kind=3 AND r.d_tag='' AND r.event_id=l.event_id
          JOIN events e ON e.id=l.event_id AND e.kind=3 AND e.pubkey=l.pubkey
          WHERE q.pubkey=$1 AND q.pubkey=l.pubkey AND q.expansion_event_id IS DISTINCT FROM l.event_id
            AND NOT relay_intel_deleted(q.pubkey,3,'',l.event_id,l.created_at)
            AND NOT EXISTS(SELECT FROM event_attributes x WHERE x.event_id=l.event_id AND x.expires_at<=extract(epoch from now())::bigint)
        `, source.pubkey, maxHops); err != nil {
			return 0, 0, err
		}
	}
	var expected, after string
	var policy int
	var hop int
	err := tx.QueryRow(ctx, `
		SELECT expansion_event_id, expansion_after, expansion_max_hops, hop
		FROM contact_list_crawl WHERE pubkey = $1 AND expansion_event_id IS NOT NULL AND (NOT expansion_done OR expansion_max_hops IS DISTINCT FROM $2)
		FOR UPDATE
	`, source.pubkey, maxHops).Scan(&expected, &after, &policy, &hop)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, nil
	}
	if err != nil || maxHops <= hop {
		return 0, 0, err
	}
	if source.foundational {
		// Never grant reachability from historical discovery depth. A stale
		// source may remain enrolled for exploration but cannot expand.
		var depth int
		if err := tx.QueryRow(ctx, `SELECT CASE
 WHEN EXISTS(SELECT FROM trust_seeds WHERE pubkey=$1 AND is_active) THEN 0
 WHEN EXISTS(SELECT FROM trust_seeds s JOIN follower_edges e ON e.follower_pubkey=s.pubkey
 JOIN contact_lists_latest c ON c.pubkey=s.pubkey AND c.event_id=e.source_event_id
 JOIN replaceable_state r ON r.pubkey=s.pubkey AND r.kind=3 AND r.d_tag='' AND r.event_id=c.event_id
 WHERE s.is_active AND e.followed_pubkey=$1 AND NOT relay_intel_deleted(s.pubkey,3,'',c.event_id,c.created_at)) THEN 1 ELSE 2 END`, source.pubkey).Scan(&depth); err != nil {
			return 0, 0, err
		}
		if depth >= maxHops {
			_, err := tx.Exec(ctx, `UPDATE contact_list_crawl SET expansion_done=true,expansion_max_hops=$2,hop=$3,expansion_after='' WHERE pubkey=$1`, source.pubkey, maxHops, depth)
			return 0, 0, err
		}
		if depth != hop {
			after = ""
			hop = depth
		}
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
		if source.current != nil {
			*source.current = crawlPage{keys[:considered], hop + 1}
		}
	}
	_, err = tx.Exec(ctx, `
		UPDATE contact_list_crawl
		SET expansion_after = $3, expansion_done = $4, expansion_max_hops = $5, hop=$6
		WHERE pubkey = $1 AND expansion_event_id = $2
	`, source.pubkey, expected, after, !hasMore && considered == len(keys), maxHops, hop)
	return inserted, removed, err
}

const coldContactResident = `(
	(q.last_complete_at < now() - interval '1 day' AND q.last_error IS NULL)
	OR (q.last_error='no_candidate' AND q.consecutive_failures>=2
	    AND q.updated_at<now()-interval '1 day' AND q.next_eligible_at>now())
)`

// Cold completed residents can yield an admission slot to an expanding
// parent. A locally known list remains intact and its author can re-enter
// through the bounded refresh seed window. Protect recent work and deferred
// expansions. Recycling occurs only when an actual suffix is blocked.
func recycleCrawlResidents(ctx context.Context, tx pgx.Tx, source string, candidates []string, limit int) (int, error) {
	tag, err := tx.Exec(ctx, `
		WITH cold AS (
			SELECT pubkey FROM contact_list_crawl q
			WHERE `+coldContactResident+`
			  AND q.expansion_done
			  AND (q.deferred_id IS NULL OR q.deferred_expires_at<=extract(epoch FROM statement_timestamp()))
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
