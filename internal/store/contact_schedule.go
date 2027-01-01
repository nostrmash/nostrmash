package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/nostr"
)

// ContactDispatch is one leased scheduling decision. Predecessor is an
// expectation, never authority to overwrite a newer local or deleted list.
type ContactDispatch struct {
	ContactListCrawlEntry
	Predecessor   string
	PredecessorAt int64
	DeferredID    string
	DeferredAt    int64
	Tier          int
	Attempts      int
	Routes        int
	Resident      int
}

// A page is current only inside the expansion transaction. Never promote
// a detached author using a historical queue hop.
type crawlPage struct {
	keys  []string
	depth int
}

// ClaimContactDispatch funds relay I/O independently of durable mutations.
// Abandoned network starts expire after an hour even across restarts.
func (a *LiveLifecycle) ClaimContactDispatch(ctx context.Context, tier, cap, hops int, maintenance, mutate bool) (ContactDispatch, error) {
	var work ContactDispatch
	if tier < 0 || tier > 4 || cap <= 0 || cap > 100000 || hops < 0 || hops > 2 {
		return work, errors.New("invalid contact crawl envelope")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	err := pgx.BeginFunc(ctx, a.pool, func(tx pgx.Tx) error {
		// The single cursor owner joins the bounded frontier to current
		// reachability. Below 8 MiB of work_mem the normal 100k-row hash
		// spills, leaving little of the statement window for selection.
		if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout='350ms'; SET LOCAL lock_timeout='125ms';
            SELECT set_config('work_mem','8MB',true)
            WHERE pg_size_bytes(current_setting('work_mem')) < 8388608`); err != nil {
			return err
		}
		if err := FenceContactCrawl(ctx, tx, a.expected); err != nil {
			return err
		}
		resident, err := lockCrawlCapacity(ctx, tx)
		if err != nil {
			return err
		}
		var turn int
		var funded, mutationReady bool
		var room int
		var page crawlPage
		if err := tx.QueryRow(ctx, `SELECT next_lane,coalesce(mutation_after<=clock_timestamp(),true),coalesce(dispatch_after<=clock_timestamp(),true),
 240-(SELECT count(*) FROM unnest(relay_starts) t WHERE t>statement_timestamp()-interval '1 hour') FROM contact_list_crawl_cursor WHERE id=1`).Scan(&turn, &mutationReady, &funded, &room); err != nil || !funded || room <= 0 {
			return err
		}
		// Give new seeds room even on a full frontier. Evict only unleased
		// scheduling metadata, never a source with unfinished expansion.
		var missing int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM (SELECT FROM trust_seeds s WHERE is_active AND NOT EXISTS(SELECT FROM contact_list_crawl WHERE pubkey=s.pubkey) LIMIT 200) seeds`).Scan(&missing); err != nil {
			return err
		}
		if need := missing + resident - cap; missing > 0 && need > 0 {
			tag, err := tx.Exec(ctx, `WITH recycle AS (
     SELECT pubkey FROM contact_list_crawl q WHERE (lease_until IS NULL OR lease_until<=now()) AND expansion_done
      AND deferred_id IS NULL
      AND NOT EXISTS(SELECT FROM trust_seeds s WHERE s.pubkey=q.pubkey AND s.is_active)
     ORDER BY hop DESC,next_eligible_at DESC,pubkey LIMIT $1 FOR UPDATE SKIP LOCKED)
    DELETE FROM contact_list_crawl q USING recycle r WHERE r.pubkey=q.pubkey`, min(need, missing))
			if err != nil {
				return err
			}
			resident -= int(tag.RowsAffected())
		}
		n, err := insertContactListCrawlSeeds(ctx, tx, max(0, min(missing, cap-resident)))
		if err != nil {
			return err
		}
		resident += n
		if _, err := tx.Exec(ctx, `UPDATE contact_list_crawl q SET hop=0,expansion_after='',expansion_done=(expansion_event_id IS NULL)
    FROM trust_seeds s WHERE s.is_active AND s.pubkey=q.pubkey AND q.hop<>0 AND (q.lease_until IS NULL OR q.lease_until<=now())`); err != nil {
			return err
		}
		// Adopt new local projection versions on the bounded scan, including
		// live ingestion and pre-existing seeds. This never certifies a relay
		// observation or treats a stale row as authority for expansion.
		if !maintenance && tier > 0 && hops > 0 {
			depth := min(hops, tier)
			source, err := selectExpansionCandidate(ctx, tx, depth, true)
			if err != nil {
				return err
			}
			if source.pubkey != "" {
				source.foundational = true
				source.current = &page
				inserted, removed, err := expandCrawlSource(ctx, tx, source, depth, max(0, cap-resident))
				if err != nil {
					return err
				}
				resident += inserted - removed
			}
			if resident == cap && mutate && mutationReady && tier >= 2 &&
				(turn == 5 || tier == 4 && turn == 4) {
				if err := rotateContactDiscovery(ctx, tx, tier, tier == 4 && turn == 5); err != nil {
					return err
				}
			}
			if resident < cap && tier >= 2 {
				n, err := seedGraphWindow(ctx, tx, cap-resident, tier)
				if err != nil {
					return err
				}
				resident += n
			}
			if tier == 4 && resident < cap {
				n, err := seedCrawlKeyWindow(ctx, tx, min(8, cap-resident))
				if err != nil {
					return err
				}
				resident += n
			}
		}
		if err := setCrawlResidentCount(ctx, tx, resident); err != nil {
			return err
		}
		// The graph snapshot is a scheduling hint only. Check active seeds
		// independently of snapshot age. Every sixth opportunity is oldest due.
		lane := turn % 6
		discovery, refresh := contactDispatchSQL, contactRefreshDispatchSQL
		args := []any{tier, maintenance, lane, mutate && mutationReady}
		if tier == 1 {
			discovery, refresh = contactDirectDispatchSQL, contactDirectRefreshDispatchSQL
		} else {
			args = append(args, page.keys, page.depth)
		}
		claim := func(query string) error {
			return tx.QueryRow(ctx, query, args...).
				Scan(&work.Pubkey, &work.Hop, &work.Token, &work.Predecessor, &work.PredecessorAt,
					&work.DeferredID, &work.DeferredAt, &work.Tier, &work.Attempts)
		}
		// Refresh and maintenance first read the known-list side of
		// the frontier. Missing authors cannot win over an eligible refresh
		// on those lanes, so only scan them when the narrower claim is empty.
		preferRefresh := tier > 0 && (maintenance || lane == 1 || lane == 3)
		query := discovery
		if preferRefresh {
			query = refresh
		}
		err = claim(query)
		if preferRefresh && !maintenance && errors.Is(err, pgx.ErrNoRows) {
			err = claim(discovery)
		}
		if errors.Is(err, pgx.ErrNoRows) {
			if resident == cap && !maintenance && mutate && mutationReady && tier >= 2 && hops > 0 {
				// Advance the discovery cycle even if every resident is waiting
				// for a future refresh. No relay budget is charged for this scan.
				_, err = tx.Exec(ctx, `UPDATE contact_list_crawl_cursor SET next_lane=(next_lane+1)%6,
 dispatch_after=clock_timestamp()+interval '15 seconds' WHERE id=1`)
				return err
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("select contact dispatch: %w", err)
		}
		// Check deletion evidence only for the one locked row, never for a
		// full candidate page. Live settlement can also discharge the hint.
		if work.DeferredID != "" {
			tag, err := tx.Exec(ctx, `UPDATE contact_list_crawl SET deferred_id=NULL,deferred_created_at=NULL,deferred_expires_at=NULL
 WHERE pubkey=$1 AND (deferred_expires_at<=extract(epoch FROM statement_timestamp())
 OR relay_intel_deleted(pubkey,3,'',deferred_id,deferred_created_at)
 OR ($2::text<>'' AND ($3>deferred_created_at OR ($3=deferred_created_at AND $2<=deferred_id))))`, work.Pubkey, work.Predecessor, work.PredecessorAt)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 1 {
				work.DeferredID, work.DeferredAt = "", 0
			}
		}
		work.Lane = "first_import"
		if work.Predecessor != "" {
			work.Lane = "bounded_refresh"
		}
		work.Resident = resident
		work.Routes = 1
		if work.Tier == 0 && work.Attempts%2 == 1 {
			work.Routes = min(room, 3)
		}
		_, err = tx.Exec(ctx, `UPDATE contact_list_crawl_cursor SET next_lane=(next_lane+1)%6,
 dispatch_after=clock_timestamp()+interval '15 seconds',
 relay_starts=ARRAY(SELECT t FROM unnest(relay_starts) t WHERE t>statement_timestamp()-interval '1 hour')
 || array_fill(clock_timestamp(),ARRAY[$1::integer]),updated_at=now() WHERE id=1`, work.Routes)
		return err
	})
	if err != nil {
		return ContactDispatch{}, err
	}
	return work, nil
}

const (
	contactDispatchSQL              = contactDispatchCritical + contactDispatchEligible + " LEFT JOIN contact_lists_latest l USING(pubkey)" + contactDispatchPick
	contactRefreshDispatchSQL       = contactDispatchCritical + contactDispatchEligible + " JOIN contact_lists_latest l USING(pubkey)" + contactDispatchPick
	contactDirectDispatchSQL        = contactDispatchCritical + contactDirectEligible + " LEFT JOIN contact_lists_latest l USING(pubkey)" + contactDispatchPick
	contactDirectRefreshDispatchSQL = contactDispatchCritical + contactDirectEligible + " JOIN contact_lists_latest l USING(pubkey)" + contactDispatchPick
)

const contactDispatchCritical = `
WITH critical AS MATERIALIZED (
 SELECT q.pubkey,0 AS tier FROM trust_seeds s JOIN contact_list_crawl q USING(pubkey)
 WHERE s.is_active AND ($4::boolean OR q.deferred_id IS NULL OR q.deferred_expires_at<=extract(epoch FROM statement_timestamp())) AND q.next_eligible_at<=now() AND (q.lease_until IS NULL OR q.lease_until<=now())
 AND NOT EXISTS(SELECT FROM spam_accounts b WHERE b.pubkey=q.pubkey)
 AND NOT EXISTS(SELECT FROM account_states a WHERE a.pubkey=q.pubkey AND state='blocked')
 ORDER BY q.next_eligible_at,q.pubkey LIMIT 1
), `

const contactDispatchEligible = `due AS NOT MATERIALIZED (
 SELECT q.pubkey,q.next_eligible_at,q.last_error IS NOT NULL retry,l.event_id IS NOT NULL refresh,
   least(CASE WHEN g.genuine_min_hops>0 THEN g.genuine_min_hops ELSE 4 END,
        CASE WHEN q.pubkey=ANY($5::text[]) THEN $6::integer ELSE 4 END) AS tier
 FROM contact_list_crawl q LEFT JOIN trust_graph_snapshot g USING(pubkey)
`

// A first-hop grant is restricted to current direct follows. The snapshot can
// lag a seed replacement, and an author enrolled on an earlier page must remain
// eligible before the next snapshot refresh.
const contactDirectEligible = `
 seed_heads AS MATERIALIZED (
   SELECT source.pubkey,c.event_id,c.created_at FROM trust_seeds source
   JOIN contact_lists_latest c ON c.pubkey=source.pubkey
   JOIN replaceable_state r ON r.pubkey=source.pubkey AND r.kind=3 AND r.d_tag=''
      AND r.event_id=c.event_id AND r.created_at=c.created_at
` + nostr.NewestAcceptedContactListSQL + `
   WHERE source.is_active AND NOT winner.verification_over_budget
     AND winner.id=c.event_id AND winner.created_at=c.created_at
     AND NOT EXISTS(SELECT FROM event_attributes x WHERE x.event_id=c.event_id
           AND x.expires_at<=extract(epoch FROM statement_timestamp())::bigint)
 ), direct AS MATERIALIZED (
   SELECT DISTINCT e.followed_pubkey AS pubkey FROM seed_heads s
   JOIN follower_edges e ON e.follower_pubkey=s.pubkey AND e.source_event_id=s.event_id
     AND e.contact_list_created_at=s.created_at
 ), due AS NOT MATERIALIZED (
   SELECT q.pubkey,q.next_eligible_at,q.last_error IS NOT NULL retry,l.event_id IS NOT NULL refresh,
     1 AS tier
   FROM direct d JOIN contact_list_crawl q USING(pubkey)
`

const contactDispatchPick = `
 WHERE $1::int>0 AND ($4::boolean OR q.deferred_id IS NULL OR q.deferred_expires_at<=extract(epoch FROM statement_timestamp())) AND ($3::int=5 OR NOT EXISTS(SELECT FROM critical))
 AND NOT EXISTS(SELECT FROM trust_seeds s WHERE s.is_active AND s.pubkey=q.pubkey)
 AND q.next_eligible_at<=now() AND (q.lease_until IS NULL OR q.lease_until<=now())
 AND NOT EXISTS(SELECT FROM spam_accounts b WHERE b.pubkey=q.pubkey)
 AND NOT EXISTS(SELECT FROM account_states a WHERE a.pubkey=q.pubkey AND state='blocked')
 AND (NOT $2::boolean OR l.event_id IS NOT NULL)
), candidates AS MATERIALIZED (
 SELECT * FROM critical
 UNION ALL
 (SELECT pubkey,tier FROM due WHERE tier<=$1
  ORDER BY CASE WHEN $3=5 THEN false WHEN $3=4 THEN NOT retry
    WHEN $3 IN(1,3) THEN NOT refresh ELSE refresh END,
    CASE WHEN $3<>5 THEN tier END,next_eligible_at,pubkey LIMIT 256)
), picked AS (
 SELECT q.pubkey,c.tier,coalesce(l.event_id,'') predecessor,coalesce(l.created_at,0) predecessor_at FROM candidates c JOIN contact_list_crawl q USING(pubkey)
 LEFT JOIN contact_lists_latest l USING(pubkey) LEFT JOIN trust_pubkeys_latest t USING(pubkey)
 WHERE q.next_eligible_at<=now() AND (q.lease_until IS NULL OR q.lease_until<=now())
 ORDER BY CASE WHEN $3=5 THEN c.tier=0 ELSE c.tier<>0 END,
  CASE WHEN $3=5 THEN false WHEN $3=4 THEN q.last_error IS NULL
    WHEN $3 IN(1,3) THEN l.event_id IS NULL ELSE l.event_id IS NOT NULL END,
  CASE WHEN $3<>5 THEN c.tier END,
  CASE WHEN $3<>5 AND c.tier>=2 THEN t.rank END NULLS LAST,
  q.next_eligible_at,q.pubkey LIMIT 1 FOR UPDATE OF q SKIP LOCKED
)
UPDATE contact_list_crawl q SET lease_token=gen_random_uuid(),lease_until=clock_timestamp()+interval '1 minute',
 attempts=attempts+1,updated_at=now() FROM picked p WHERE p.pubkey=q.pubkey
 RETURNING q.pubkey,q.hop,q.lease_token::text,p.predecessor,p.predecessor_at,
 coalesce(q.deferred_id,''),coalesce(q.deferred_created_at,0),p.tier,q.attempts`

// A funded turn can exchange one cold deeper resident for a new
// discovery. The cursor lock serializes the exchange and protects the cap.
// Keep due work, active claims, unfinished expansion and deferred versions.
func rotateContactDiscovery(ctx context.Context, tx pgx.Tx, tier int, passive bool) error {
	var replaced string
	err := tx.QueryRow(ctx, `
		SELECT q.pubkey FROM contact_list_crawl q
		WHERE q.hop>=2 AND q.next_eligible_at>now() AND `+coldContactResident+`
		  AND q.expansion_done
		  AND (q.deferred_id IS NULL OR q.deferred_expires_at<=extract(epoch FROM statement_timestamp()))
		  AND (q.lease_until IS NULL OR q.lease_until<=now())
		  AND NOT EXISTS (SELECT FROM trust_seeds ts WHERE ts.pubkey=q.pubkey AND ts.is_active)
		  AND NOT EXISTS (SELECT FROM trust_graph_snapshot g WHERE g.pubkey=q.pubkey AND g.genuine_min_hops=1)
		ORDER BY q.next_eligible_at DESC,q.hop DESC,q.pubkey DESC LIMIT 1 FOR UPDATE OF q SKIP LOCKED
	`).Scan(&replaced)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}

	var enrolled int
	if passive {
		enrolled, err = seedCrawlKeyWindow(ctx, tx, 1)
	} else {
		enrolled, err = seedGraphWindow(ctx, tx, 1, tier)
	}
	if err != nil || enrolled == 0 {
		return err
	}
	_, err = tx.Exec(ctx, `DELETE FROM contact_list_crawl WHERE pubkey=$1`, replaced)
	return err
}

func seedGraphWindow(ctx context.Context, tx pgx.Tx, room, tier int) (int, error) {
	var inserted int
	err := tx.QueryRow(ctx, `WITH page AS MATERIALIZED (
  SELECT g.pubkey,g.genuine_min_hops AS depth FROM trust_graph_snapshot g
  WHERE g.pubkey>(SELECT graph_after FROM contact_list_crawl_cursor WHERE id=1)
  ORDER BY g.pubkey LIMIT 128
 ), enrolled AS (
  INSERT INTO contact_list_crawl(pubkey,hop)
  SELECT p.pubkey,p.depth FROM page p WHERE p.depth BETWEEN 1 AND $2
    AND NOT EXISTS (SELECT FROM contact_list_crawl q WHERE q.pubkey=p.pubkey)
    AND NOT EXISTS (SELECT FROM spam_accounts b WHERE b.pubkey=p.pubkey)
    AND NOT EXISTS (SELECT FROM account_states a WHERE a.pubkey=p.pubkey AND state='blocked')
  ORDER BY p.pubkey LIMIT $1
  ON CONFLICT(pubkey) DO NOTHING RETURNING pubkey
 ), advanced AS (
  UPDATE contact_list_crawl_cursor
   SET graph_after=coalesce((SELECT max(pubkey) FROM enrolled),(SELECT max(pubkey) FROM page),'') WHERE id=1
 ) SELECT count(*) FROM enrolled`, room, tier).Scan(&inserted)
	return inserted, err
}

// Initially pace at the full physical WAL brake. A crash, failed
// transaction or lost acknowledgement cannot release capacity early.
func ReserveContactMutation(ctx context.Context, tx pgx.Tx, token string) error {
	tag, err := tx.Exec(ctx, `UPDATE contact_list_crawl_cursor
 SET mutation_after=clock_timestamp()+interval '300 seconds', mutation_token=$1::uuid
 WHERE id=1 AND (mutation_after IS NULL OR mutation_after<=clock_timestamp())`, token)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrContactMutationHeld
	}
	return nil
}

// Pace at 6 GiB per hour plus one 512 MiB boundary operation. Account
// for cluster activity through commit, including concurrent ingestion.
// The margin covers follow-up accounting and measurement uncertainty.
func contactMutationDelay(wal int64) time.Duration {
	if wal < 0 || wal >= 256<<20 {
		return 300 * time.Second
	}
	charge := max(int64(32<<20), wal*2)
	return time.Duration((charge*300+(512<<20)-1)/(512<<20)) * time.Second
}

var ErrContactMutationHeld = errors.New("contact mutation held")

// ConfirmContactObservation records a signed exact replay without creating
// a job or touching the projection. Recheck under the coordinate to avoid
// extending the interval across a concurrent deletion or replacement.
func (a *LiveLifecycle) ConfirmContactObservation(ctx context.Context, work ContactDispatch, id string, cooldown time.Duration) error {
	if id == "" || work.Predecessor != id || cooldown <= 0 {
		return ErrContactMutationHeld
	}
	return a.finishContactListClaim(ctx, work.ContactListCrawlEntry, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT relay_intel_lock_coordinate($1,3,'')", work.Pubkey); err != nil {
			return err
		}
		if err := LockContactCrawlFirstImportTx(ctx, tx, work.ContactListCrawlEntry); err != nil {
			return err
		}
		state, err := checkContactCrawlWinner(ctx, tx, work.Pubkey, id)
		if err != nil {
			return err
		}
		if state != "current" {
			return ErrContactMutationHeld
		}
		return MarkContactListFirstImportFetchedTx(ctx, tx, work.ContactListCrawlEntry, id, cooldown)
	})
}

// ReserveContactRetirementWindow also covers the immediate startup drain.
// Consume the interval before selection even on failure or worker loss.
func (s *PostgresStore) ReserveContactRetirementWindow(ctx context.Context, ref LifecycleProposalRef) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	defer cancel()
	var granted bool
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := FenceContactCrawl(ctx, tx, ref); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE contact_list_crawl_cursor SET retirement_after=clock_timestamp()+interval '1 hour'
 WHERE id=1 AND (retirement_after IS NULL OR retirement_after<=statement_timestamp())`)
		granted = tag.RowsAffected() == 1
		return err
	})
	return granted && err == nil, err
}

// DeferContactChange settles a network observation with no job. The leased
// author is the only row touched. A later retry still needs the signed event.
func (a *LiveLifecycle) DeferContactChange(ctx context.Context, work ContactDispatch, id string, createdAt int64, expiresAt *int64) error {
	return a.finishContactListClaim(ctx, work.ContactListCrawlEntry, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE contact_list_crawl
 SET deferred_id=$3, deferred_created_at=$4,deferred_expires_at=$5, last_error='available_deferred',
 next_eligible_at=now()+interval '60 seconds',updated_at=now(), lease_token=NULL,lease_until=NULL
 WHERE pubkey=$1 AND lease_token=$2::uuid AND lease_until>statement_timestamp()
 AND (deferred_id IS NULL OR deferred_created_at<$4 OR (deferred_created_at=$4 AND deferred_id>=$3))
 AND NOT relay_intel_deleted($1,3,'',$3,$4)`, work.Pubkey, work.Token, id, createdAt, expiresAt)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrContactMutationHeld
		}
		return nil
	})
}
