package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

// ContactListCrawlEntry is one pubkey claimed for a contact-list fetch.
type ContactListCrawlEntry struct {
	Pubkey string
	Hop    int
	Token  string
	Lane   string
}

type contactListCrawlCursor struct {
	RecentActivityAt *int64
	Pubkey           string
	InNullActivity   bool
	NextSeedAt       time.Time
}

type contactListSeedCandidate struct {
	Pubkey           string
	RecentActivityAt *int64
}

func (c contactListCrawlCursor) seedMode() string {
	if c.InNullActivity {
		return "nulls"
	}
	if c.RecentActivityAt != nil {
		return "row"
	}
	return "begin"
}

// SeedContactListCrawl queues up to batch hop-0 pubkeys. Active trust seeds
// come first. The rest are note authors in profile_public_stats who have no
// contact_lists_latest row, walked with a keyset cursor so a full pass does
// not rescan the stats index on every cycle. Authors already queued are left
// alone (ON CONFLICT DO NOTHING), including their hop and cooldown.
func (s *PostgresStore) SeedContactListCrawl(ctx context.Context, batch int, rescanInterval time.Duration, cap int) (int, error) {
	if s == nil || s.pool == nil {
		return 0, fmt.Errorf("store is not initialized")
	}
	if batch <= 0 || cap <= 0 {
		return 0, nil
	}
	if rescanInterval <= 0 {
		rescanInterval = 6 * time.Hour
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin contact list crawl seed: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	resident, err := lockCrawlCapacity(ctx, tx)
	if err != nil {
		return 0, err
	}
	batch = min(batch, max(0, cap-resident))
	if batch == 0 {
		return 0, tx.Commit(ctx)
	}
	inserted, err := insertContactListCrawlSeeds(ctx, tx, batch)
	if err != nil {
		return 0, err
	}
	remaining := batch - inserted
	if remaining >= 3 {
		n, seedErr := seedCrawlKeyWindow(ctx, tx, max(1, remaining/4))
		if seedErr != nil {
			return 0, seedErr
		}
		inserted += n
	}
	if remaining := batch - inserted; remaining > 0 {
		n, seedErr := seedContactListAuthors(ctx, tx, remaining, rescanInterval)
		if seedErr != nil {
			return 0, seedErr
		}
		inserted += n
	}
	if err := setCrawlResidentCount(ctx, tx, resident+inserted); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit contact list crawl seed: %w", err)
	}
	return inserted, nil
}

func insertContactListCrawlSeeds(ctx context.Context, tx pgx.Tx, limit int) (int, error) {
	tag, err := tx.Exec(ctx, `
		INSERT INTO contact_list_crawl (pubkey, hop, next_eligible_at)
		SELECT pubkey, 0, now()
		FROM trust_seeds
		WHERE is_active
		  AND pubkey <> ''
		  AND NOT EXISTS (
			SELECT 1 FROM contact_list_crawl q WHERE q.pubkey = trust_seeds.pubkey
		  )
		ORDER BY pubkey
		LIMIT $1
		ON CONFLICT (pubkey) DO NOTHING
	`, limit)
	if err != nil {
		return 0, fmt.Errorf("insert contact list crawl seeds: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

func seedContactListAuthors(ctx context.Context, tx pgx.Tx, limit int, rescanInterval time.Duration) (int, error) {
	if _, err := tx.Exec(ctx, `
		INSERT INTO contact_list_crawl_cursor (id) VALUES (1)
		ON CONFLICT DO NOTHING
	`); err != nil {
		return 0, fmt.Errorf("ensure contact list crawl cursor: %w", err)
	}

	var cursor contactListCrawlCursor
	err := tx.QueryRow(ctx, `
		SELECT recent_activity_at, pubkey, in_null_activity, next_seed_at
		FROM contact_list_crawl_cursor
		WHERE id = 1
		FOR UPDATE
	`).Scan(&cursor.RecentActivityAt, &cursor.Pubkey, &cursor.InNullActivity, &cursor.NextSeedAt)
	if err != nil {
		return 0, fmt.Errorf("lock contact list crawl cursor: %w", err)
	}
	if cursor.NextSeedAt.After(time.Now()) {
		return 0, nil
	}

	rows, err := queryContactListSeedCandidates(ctx, tx, cursor, limit)
	if err != nil {
		return 0, err
	}
	inserted := 0
	if len(rows) > 0 {
		pubkeys := make([]string, 0, len(rows))
		for _, row := range rows {
			if row.Pubkey == "" {
				continue
			}
			pubkeys = append(pubkeys, row.Pubkey)
		}
		if len(pubkeys) > 0 {
			tag, execErr := tx.Exec(ctx, `
				INSERT INTO contact_list_crawl (pubkey, hop, next_eligible_at)
				SELECT pubkey, 0, now()
				FROM unnest($1::text[]) AS pubkey
				ON CONFLICT (pubkey) DO NOTHING
			`, pubkeys)
			if execErr != nil {
				return 0, fmt.Errorf("insert contact list crawl authors: %w", execErr)
			}
			inserted = int(tag.RowsAffected())
		}
	}
	if err := advanceContactListSeedCursor(ctx, tx, rows, limit, rescanInterval); err != nil {
		return 0, err
	}
	return inserted, nil
}

// seedCrawlKeyWindow alternates between known metadata (including passive
// authors) and current lists that otherwise have no refresh schedule.
func seedCrawlKeyWindow(ctx context.Context, tx pgx.Tx, limit int) (int, error) {
	var lane int
	if err := tx.QueryRow(ctx, `
		UPDATE contact_list_crawl_cursor SET next_key_seed_lane = 1 - next_key_seed_lane
		WHERE id = 1 RETURNING next_key_seed_lane
	`).Scan(&lane); err != nil {
		return 0, err
	}
	table, cursor := "profiles_latest", "passive_seed_after"
	if lane == 1 {
		table, cursor = "contact_lists_latest", "refresh_seed_after"
	}
	// The table and cursor identifiers come exclusively from the two fixed
	// lanes above. Bound the raw key scan before probing queue membership.
	var inserted int
	err := tx.QueryRow(ctx, `
		WITH key_window AS MATERIALIZED (
			SELECT pubkey FROM `+table+`
			WHERE pubkey > (SELECT `+cursor+` FROM contact_list_crawl_cursor WHERE id = 1)
			ORDER BY pubkey LIMIT greatest(128,$1)
		), enrolled AS (
			INSERT INTO contact_list_crawl (pubkey, hop, next_eligible_at)
			SELECT k.pubkey, 4, now() FROM key_window k
			WHERE NOT EXISTS (SELECT FROM contact_list_crawl q WHERE q.pubkey=k.pubkey)
			  AND NOT EXISTS (SELECT FROM spam_accounts b WHERE b.pubkey=k.pubkey)
			  AND NOT EXISTS (SELECT FROM account_states a WHERE a.pubkey=k.pubkey AND state='blocked')
			ORDER BY k.pubkey LIMIT $1
			ON CONFLICT (pubkey) DO NOTHING RETURNING pubkey
		)
		UPDATE contact_list_crawl_cursor
		SET `+cursor+` = coalesce((SELECT max(pubkey) FROM enrolled),(SELECT max(pubkey) FROM key_window),'')
		WHERE id = 1 RETURNING (SELECT count(*) FROM enrolled)
	`, limit).Scan(&inserted)
	return inserted, err
}

// queryContactListSeedCandidates walks profile_public_stats in
// (recent_activity_at DESC NULLS LAST, pubkey ASC) order. Driving off that
// index, the same way author metadata discovery does, avoids scanning events.
func queryContactListSeedCandidates(ctx context.Context, tx pgx.Tx, cursor contactListCrawlCursor, limit int) ([]contactListSeedCandidate, error) {
	switch cursor.seedMode() {
	case "nulls":
		return queryContactListSeedNulls(ctx, tx, cursor.Pubkey, limit)
	case "row":
		if cursor.RecentActivityAt == nil {
			return queryContactListSeedBegin(ctx, tx, limit)
		}
		rows, err := queryContactListSeedRows(ctx, tx, *cursor.RecentActivityAt, cursor.Pubkey, limit)
		if err != nil || len(rows) >= limit {
			return rows, err
		}
		nulls, err := queryContactListSeedNulls(ctx, tx, "", limit-len(rows))
		if err != nil {
			return nil, err
		}
		return append(rows, nulls...), nil
	default:
		return queryContactListSeedBegin(ctx, tx, limit)
	}
}

const contactListSeedFromStats = `
	SELECT pps.pubkey, pps.recent_activity_at
	FROM profile_public_stats pps
	WHERE pps.note_count > 0
	  AND NOT EXISTS (
		SELECT 1 FROM contact_lists_latest c WHERE c.pubkey = pps.pubkey
	  )
	  AND NOT EXISTS (
		SELECT 1 FROM contact_list_crawl q WHERE q.pubkey = pps.pubkey
	  )
`

func queryContactListSeedBegin(ctx context.Context, tx pgx.Tx, limit int) ([]contactListSeedCandidate, error) {
	rows, err := tx.Query(ctx, contactListSeedFromStats+`
		ORDER BY pps.recent_activity_at DESC NULLS LAST, pps.pubkey ASC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("query contact list crawl seed page: %w", err)
	}
	return scanContactListSeedCandidates(rows)
}

func queryContactListSeedRows(ctx context.Context, tx pgx.Tx, activity int64, pubkey string, limit int) ([]contactListSeedCandidate, error) {
	rows, err := tx.Query(ctx, contactListSeedFromStats+`
		  AND pps.recent_activity_at IS NOT NULL
		  AND (
			pps.recent_activity_at < $2
			OR (pps.recent_activity_at = $2 AND pps.pubkey > $3)
		  )
		ORDER BY pps.recent_activity_at DESC, pps.pubkey ASC
		LIMIT $1
	`, limit, activity, pubkey)
	if err != nil {
		return nil, fmt.Errorf("query contact list crawl seed page: %w", err)
	}
	return scanContactListSeedCandidates(rows)
}

func queryContactListSeedNulls(ctx context.Context, tx pgx.Tx, pubkey string, limit int) ([]contactListSeedCandidate, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := tx.Query(ctx, contactListSeedFromStats+`
		  AND pps.recent_activity_at IS NULL
		  AND pps.pubkey > $2
		ORDER BY pps.pubkey ASC
		LIMIT $1
	`, limit, pubkey)
	if err != nil {
		return nil, fmt.Errorf("query contact list crawl seed page: %w", err)
	}
	return scanContactListSeedCandidates(rows)
}

func scanContactListSeedCandidates(rows pgx.Rows) ([]contactListSeedCandidate, error) {
	defer rows.Close()
	out := make([]contactListSeedCandidate, 0)
	for rows.Next() {
		var row contactListSeedCandidate
		if err := rows.Scan(&row.Pubkey, &row.RecentActivityAt); err != nil {
			return nil, fmt.Errorf("scan contact list crawl seed candidate: %w", err)
		}
		row.Pubkey = strings.TrimSpace(row.Pubkey)
		if row.Pubkey == "" {
			continue
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read contact list crawl seed candidates: %w", err)
	}
	return out, nil
}

func advanceContactListSeedCursor(ctx context.Context, tx pgx.Tx, rows []contactListSeedCandidate, limit int, rescanInterval time.Duration) error {
	if len(rows) < limit {
		_, err := tx.Exec(ctx, `
			UPDATE contact_list_crawl_cursor
			SET recent_activity_at = NULL,
			    pubkey = '',
			    in_null_activity = false,
			    next_seed_at = $1,
			    updated_at = now()
			WHERE id = 1
		`, time.Now().UTC().Add(rescanInterval))
		if err != nil {
			return fmt.Errorf("pause contact list crawl seed cursor: %w", err)
		}
		return nil
	}
	last := rows[len(rows)-1]
	_, err := tx.Exec(ctx, `
		UPDATE contact_list_crawl_cursor
		SET recent_activity_at = $1,
		    pubkey = $2,
		    in_null_activity = $3,
		    next_seed_at = now(),
		    updated_at = now()
		WHERE id = 1
	`, last.RecentActivityAt, last.Pubkey, last.RecentActivityAt == nil)
	if err != nil {
		return fmt.Errorf("advance contact list crawl seed cursor: %w", err)
	}
	return nil
}

// ClaimContactListCrawl rotates discovery, refresh and retry preference. A
// live lease never hides the real scheduled due time on the queue row.
func (s *PostgresStore) ClaimContactListCrawl(ctx context.Context, limit int, lease time.Duration) ([]ContactListCrawlEntry, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	if limit <= 0 || lease <= 0 {
		return nil, nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var nextLane int
	err = tx.QueryRow(ctx, `
		UPDATE contact_list_crawl_cursor SET next_lane = (next_lane + 1) % 3
		WHERE id = 1 RETURNING (next_lane + 2) % 3
	`).Scan(&nextLane)
	if err != nil {
		return nil, fmt.Errorf("rotate contact-list crawl lane: %w", err)
	}

	out := make([]ContactListCrawlEntry, 0, limit)
	lanes := []string{"discovery", "refresh", "retry"}
	predicates := []string{
		"last_fetched_at IS NULL AND last_error IS NULL AND lease_token IS NULL",
		"last_fetched_at IS NOT NULL AND last_error IS NULL AND lease_token IS NULL",
		"(last_error IS NOT NULL OR lease_token IS NOT NULL)",
	}
	// Take at least one per lane when all three have work. Any unused quota
	// is available to other lanes in a final oldest-due pass.
	for i := range lanes {
		if len(out) >= limit {
			break
		}
		lane := (nextLane + i) % len(lanes)
		entries, err := claimCrawlLane(ctx, tx, predicates[lane], lanes[lane], min(max(1, limit/3), limit-len(out)), lease)
		if err != nil {
			return nil, err
		}
		out = append(out, entries...)
	}
	if len(out) < limit {
		entries, err := claimCrawlLane(ctx, tx, "true", "overflow", limit-len(out), lease)
		if err != nil {
			return nil, err
		}
		out = append(out, entries...)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

// ClaimContactListFirstImport fences a single approved author in the existing due queue.
// This mode never seeds or expands the queue. Subsequent acceptance
// repeats the predecessor proof under the common author-coordinate lock.
func (s *PostgresStore) ClaimContactListFirstImport(ctx context.Context, author string, lease time.Duration) ([]ContactListCrawlEntry, error) {
	if !contactlist.ValidPubkey(author) {
		return nil, fmt.Errorf("first-import canary requires one valid author")
	}
	return s.claimContactListFirstImport(ctx, author, lease, nil, 0)
}

func (s *PostgresStore) ClaimNextContactListFirstImport(ctx context.Context, lease time.Duration) ([]ContactListCrawlEntry, error) {
	return s.claimContactListFirstImport(ctx, "", lease, nil, 0)
}

func (a *LiveLifecycle) ClaimContactListFirstImport(ctx context.Context, author string, lease time.Duration) ([]ContactListCrawlEntry, error) {
	if !contactlist.ValidPubkey(author) {
		return nil, fmt.Errorf("first-import canary requires one valid author")
	}
	return a.claimContactListFirstImport(ctx, author, lease, &a.expected, 0)
}

func (a *LiveLifecycle) ClaimNextContactListFirstImport(ctx context.Context, lease time.Duration) ([]ContactListCrawlEntry, error) {
	return a.claimContactListFirstImport(ctx, "", lease, &a.expected, 0)
}

func (s *PostgresStore) ClaimContactListRefresh(ctx context.Context, author, predecessor string, lease time.Duration) ([]ContactListCrawlEntry, error) {
	return s.claimContactListRefresh(ctx, author, predecessor, lease, LifecycleProposalRef{}, 0)
}

func (a *LiveLifecycle) ClaimContactListRefresh(ctx context.Context, author, predecessor string, lease time.Duration) ([]ContactListCrawlEntry, error) {
	return a.claimContactListRefresh(ctx, author, predecessor, lease, a.expected, 0)
}

// ClaimOrEnrollContactListRefresh allows one explicitly granted current source
// to enter the bounded frontier independently of the first-import scheduler.
func (a *LiveLifecycle) ClaimOrEnrollContactListRefresh(ctx context.Context, author, predecessor string, lease time.Duration, cap int) ([]ContactListCrawlEntry, error) {
	if a.expected.Generation == 0 {
		cap = 0
	}
	return a.claimContactListRefresh(ctx, author, predecessor, lease, a.expected, cap)
}

// Claim only the exact predecessor specified in the permit. The commit path
// checks the signed source and graph coordinates again under the writer lock.
func (s *PostgresStore) claimContactListRefresh(ctx context.Context, author, predecessor string, lease time.Duration, authority LifecycleProposalRef, cap int) ([]ContactListCrawlEntry, error) {
	if s == nil || s.pool == nil || !contactlist.ValidPubkey(author) || !contactlist.ValidPubkey(predecessor) || lease <= 0 || cap < 0 {
		return nil, fmt.Errorf("contact-list refresh requires an exact author and predecessor")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '350ms'; SET LOCAL lock_timeout = '125ms'`); err != nil {
		return nil, err
	}
	if err := FenceContactCrawl(ctx, tx, authority); err != nil {
		return nil, err
	}
	const predicate = `pubkey=$3 AND EXISTS (SELECT FROM contact_lists_latest WHERE pubkey=$3 AND event_id=$4)
		AND NOT EXISTS (SELECT FROM spam_accounts WHERE pubkey=$3)
		AND NOT EXISTS (SELECT FROM account_states WHERE pubkey=$3 AND state='blocked')`
	entries, err := claimCrawlLane(ctx, tx, predicate, "bounded_refresh", 1, lease, author, predecessor)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 && cap > 0 {
		enrolled, err := enrollContactListRefresh(ctx, tx, author, predecessor, cap)
		if err != nil || !enrolled {
			return nil, err
		}
		entries, err = claimCrawlLane(ctx, tx, predicate, "bounded_refresh", 1, lease, author, predecessor)
		if err != nil || len(entries) == 0 {
			return nil, err
		}
	}
	return entries, tx.Commit(ctx)
}

func enrollContactListRefresh(ctx context.Context, tx pgx.Tx, author, predecessor string, cap int) (bool, error) {
	resident, err := lockCrawlCapacity(ctx, tx)
	if err != nil || resident >= cap {
		return false, err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO contact_list_crawl (pubkey, hop, found_list)
		SELECT pubkey, 0, true FROM contact_lists_latest WHERE pubkey=$1 AND event_id=$2
		ON CONFLICT (pubkey) DO NOTHING`, author, predecessor)
	if err != nil || tag.RowsAffected() == 0 {
		return false, err
	}
	return true, setCrawlResidentCount(ctx, tx, resident+1)
}

// ClaimOrEnrollContactListFirstImport claims existing work first, and can
// enroll one locally active, genuinely unseeded author under active authority.
func (a *LiveLifecycle) ClaimOrEnrollContactListFirstImport(ctx context.Context, author string, lease time.Duration, cap int) ([]ContactListCrawlEntry, error) {
	if a.expected.Generation == 0 {
		cap = 0
	}
	if author != "" && !contactlist.ValidPubkey(author) || cap < 0 {
		return nil, errors.New("first-import enrollment requires a valid author and bounded eligible work")
	}
	return a.claimContactListFirstImport(ctx, author, lease, &a.expected, cap)
}

func (s *PostgresStore) claimContactListFirstImport(ctx context.Context, author string, lease time.Duration, authority *LifecycleProposalRef, cap int) ([]ContactListCrawlEntry, error) {
	if s == nil || s.pool == nil || lease <= 0 {
		return nil, fmt.Errorf("first-import claim is unavailable")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '350ms'; SET LOCAL lock_timeout = '125ms'`); err != nil {
		return nil, fmt.Errorf("set first-import claim timeouts: %w", err)
	}
	if authority != nil {
		if err := FenceContactCrawl(ctx, tx, *authority); err != nil {
			return nil, err
		}
	}
	const predicate = `
		($3::text = '' OR pubkey = $3) AND found_list IS NOT TRUE
        AND NOT EXISTS (SELECT FROM spam_accounts b WHERE b.pubkey=contact_list_crawl.pubkey)
        AND NOT EXISTS (SELECT FROM account_states a WHERE a.pubkey=contact_list_crawl.pubkey AND a.state='blocked')
        AND NOT EXISTS (
		    SELECT 1 FROM contact_lists_latest WHERE contact_lists_latest.pubkey = contact_list_crawl.pubkey
		) AND NOT EXISTS (
		    SELECT 1 FROM events WHERE events.pubkey = contact_list_crawl.pubkey AND events.kind = 3
		) AND NOT EXISTS (
		    SELECT 1 FROM replaceable_state WHERE replaceable_state.pubkey = contact_list_crawl.pubkey AND kind = 3 AND d_tag = ''
		) AND NOT EXISTS (
		    SELECT 1 FROM follower_edges WHERE follower_pubkey = contact_list_crawl.pubkey
		)`
	entries, err := claimCrawlLane(ctx, tx, predicate, "first_import", 1, lease, author)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 && cap > 0 {
		enrolled, err := enrollContactListFirstImport(ctx, tx, author, cap)
		if err != nil || enrolled == "" {
			return nil, err
		}
		entries, err = claimCrawlLane(ctx, tx, predicate, "first_import", 1, lease, enrolled)
		if err != nil || len(entries) == 0 {
			// A concurrent ordinary import can establish a predecessor.
			// Roll back the enrollment if its first-import claim no longer fits.
			return nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return entries, nil
}

func enrollContactListFirstImport(ctx context.Context, tx pgx.Tx, author string, cap int) (string, error) {
	var candidate string
	err := tx.QueryRow(ctx, `
		WITH candidates AS MATERIALIZED (
		    SELECT pubkey, recent_activity_at FROM profile_public_stats
		    WHERE $1 <> '' AND pubkey = $1 AND recent_activity_at IS NOT NULL
		    UNION ALL
		    (SELECT pubkey, recent_activity_at FROM profile_public_stats
		     WHERE $1 = '' AND recent_activity_at IS NOT NULL
		     ORDER BY recent_activity_at DESC NULLS LAST, pubkey LIMIT 128)
		)
		SELECT c.pubkey FROM candidates c
		WHERE c.pubkey ~ '^[0-9a-f]{64}$'
		  AND NOT EXISTS (SELECT FROM contact_list_crawl q WHERE q.pubkey=c.pubkey)
		  AND NOT EXISTS (SELECT FROM contact_lists_latest w WHERE w.pubkey=c.pubkey)
		  AND NOT EXISTS (SELECT FROM events e WHERE e.pubkey=c.pubkey AND e.kind=3)
		  AND NOT EXISTS (SELECT FROM replaceable_state w WHERE w.pubkey=c.pubkey AND w.kind=3 AND w.d_tag='')
		  AND NOT EXISTS (SELECT FROM follower_edges e WHERE e.follower_pubkey=c.pubkey)
		  AND NOT EXISTS (SELECT FROM spam_accounts a WHERE a.pubkey=c.pubkey)
		  AND NOT EXISTS (SELECT FROM account_states a WHERE a.pubkey=c.pubkey AND a.state='blocked')
		ORDER BY c.recent_activity_at DESC NULLS LAST, c.pubkey LIMIT 1
	`, author).Scan(&candidate)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("select bounded first-import enrollment: %w", err)
	}
	resident, err := lockCrawlCapacity(ctx, tx)
	if err != nil || resident >= cap {
		return "", err
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO contact_list_crawl (pubkey, hop) VALUES ($1, 0)
		ON CONFLICT (pubkey) DO NOTHING
	`, candidate)
	if err != nil || tag.RowsAffected() == 0 {
		return "", err
	}
	return candidate, setCrawlResidentCount(ctx, tx, resident+1)
}

func claimCrawlLane(ctx context.Context, tx pgx.Tx, predicate, lane string, limit int, lease time.Duration, extra ...any) ([]ContactListCrawlEntry, error) {
	// predicate is a fixed caller-owned expression, never request data.
	args := append([]any{limit, lease.Seconds()}, extra...)
	rows, err := tx.Query(ctx, `
		WITH picked AS (
			SELECT pubkey, next_eligible_at
			FROM contact_list_crawl
			WHERE next_eligible_at <= now() AND (lease_until IS NULL OR lease_until <= now()) AND (`+predicate+`)
			ORDER BY next_eligible_at, hop, pubkey LIMIT $1 FOR UPDATE SKIP LOCKED
		), claimed AS (
			UPDATE contact_list_crawl q
			SET lease_token = gen_random_uuid(), lease_until = now() + make_interval(secs => $2),
			    attempts = q.attempts + 1, updated_at = now()
			FROM picked p WHERE q.pubkey = p.pubkey
			RETURNING q.pubkey, q.hop, q.lease_token::text
		)
		SELECT c.* FROM claimed c JOIN picked p USING(pubkey)
		ORDER BY p.next_eligible_at, c.hop, c.pubkey
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("claim %s contact-list crawl lane: %w", lane, err)
	}
	defer rows.Close()
	var out []ContactListCrawlEntry
	for rows.Next() {
		entry := ContactListCrawlEntry{Lane: lane}
		if err := rows.Scan(&entry.Pubkey, &entry.Hop, &entry.Token); err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	return out, rows.Err()
}

var ErrContactCrawlLeaseLost = errors.New("contact-list crawl claim expired or was replaced")

// LockContactCrawlFirstImportTx serializes a worker handoff with release of
// the same author claim. Reconnects or newer claims cannot inherit its work.
func LockContactCrawlFirstImportTx(ctx context.Context, tx pgx.Tx, entry ContactListCrawlEntry) error {
	var pubkey string
	err := tx.QueryRow(ctx, `SELECT pubkey FROM contact_list_crawl
		WHERE pubkey=$1 AND lease_token=$2::uuid AND lease_until>statement_timestamp() FOR UPDATE`,
		entry.Pubkey, entry.Token).Scan(&pubkey)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrContactCrawlLeaseLost
	}
	return err
}

func (a *LiveLifecycle) ReleaseUnqueuedContactListFirstImport(ctx context.Context, entry ContactListCrawlEntry) error {
	return a.finishContactListClaim(ctx, entry, func(tx pgx.Tx) error {
		if err := LockContactCrawlFirstImportTx(ctx, tx, entry); errors.Is(err, ErrContactCrawlLeaseLost) {
			return nil
		} else if err != nil {
			return err
		}
		queued, err := jobs.HasOutstandingContactCrawlImportTx(ctx, tx, entry.Token)
		if err != nil || queued {
			return err
		}
		return releaseContactListFirstImportTx(ctx, tx, entry)
	})
}

// SettleUnusedContactCrawlImport releases a worker's exact lease on an unused
// terminal attempt. The original lease time remains a retry floor and the
// process grant remains charged for the attempt.
func (s *PostgresStore) SettleUnusedContactCrawlImport(ctx context.Context, claim jobs.Job, input jobs.ContactCrawlImportPayload, reason string, repair string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '350ms'; SET LOCAL lock_timeout = '125ms'`); err != nil {
			return err
		}
		if err := FenceContactCrawl(ctx, tx, LifecycleProposalRef{input.LifecycleGeneration, input.LifecycleDigest}); err != nil {
			return err
		}
		if err := jobs.LockContactCrawlImportTx(ctx, tx, claim); err != nil {
			return err
		}
		// Do not lose a later owner's lease when an old job expires.
		tag, err := tx.Exec(ctx, `UPDATE contact_list_crawl SET last_error=$3,
         next_eligible_at=now()+ interval '30 minutes'*(1<<least(consecutive_failures,4)),
         consecutive_failures=least(consecutive_failures+1,4),
         lease_token=NULL,lease_until=NULL,updated_at=now()
         WHERE pubkey=$1 AND lease_token=$2::uuid`, input.Author, input.ClaimToken, reason)
		if err != nil || tag.RowsAffected() == 0 || !contactlist.ValidPubkey(repair) || !input.ValidUntil.After(time.Now()) {
			return err
		}
		// One repair per funded attempt. The ordinary guarded worker owns
		// rebuilds, including high-history hubs. Preserve outstanding claims.
		_, err = tx.Exec(ctx, `INSERT INTO pending_profile_stats_recomputes(pubkey,requires_public_stats)
        SELECT $1,true WHERE NOT EXISTS(SELECT FROM pending_profile_stats_recomputes OFFSET 199 LIMIT 1)
        ON CONFLICT(pubkey) DO UPDATE SET requires_public_stats=true,
        marked_at=greatest(clock_timestamp(),pending_profile_stats_recomputes.marked_at+interval '1 microsecond')
        WHERE NOT pending_profile_stats_recomputes.requires_public_stats`, repair)
		return err
	})
}

func releaseContactListFirstImportTx(ctx context.Context, tx pgx.Tx, entry ContactListCrawlEntry) error {
	_, err := tx.Exec(ctx, `UPDATE contact_list_crawl SET next_eligible_at=greatest(next_eligible_at,lease_until),
		lease_token=NULL,lease_until=NULL,updated_at=now() WHERE pubkey=$1 AND lease_token=$2::uuid`, entry.Pubkey, entry.Token)
	return err
}

// MarkContactListCrawlFetched records a completed scoped check and queues an
// expansion slice for the observed candidate. It cannot acknowledge an old lease.
func (s *PostgresStore) MarkContactListCrawlFetched(ctx context.Context, entry ContactListCrawlEntry, winner string, maxHops int, cooldown time.Duration) error {
	return markContactListCrawlFetched(ctx, s.pool, entry, winner, maxHops, cooldown)
}

func (a *LiveLifecycle) MarkContactListCrawlFetched(ctx context.Context, entry ContactListCrawlEntry, winner string, _ int, cooldown time.Duration) error {
	return a.finishContactListClaim(ctx, entry, func(tx pgx.Tx) error {
		return MarkContactListFirstImportFetchedTx(ctx, tx, entry, winner, cooldown)
	})
}

func MarkContactListFirstImportFetchedTx(ctx context.Context, tx pgx.Tx, entry ContactListCrawlEntry, winner string, cooldown time.Duration) error {
	// Expansion is consumed only by the funded scheduler, which rechecks
	// both the active reachability and effective depth before each page.
	return markContactListCrawlFetched(ctx, tx, entry, winner, 2, cooldown)
}

func markContactListCrawlFetched(ctx context.Context, q interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, entry ContactListCrawlEntry, winner string, maxHops int, cooldown time.Duration) error {
	found := winner != ""
	tag, err := q.Exec(ctx, `
		UPDATE contact_list_crawl
		SET last_fetched_at = now(), last_complete_at = now(), found_list = $2, last_error = NULL,
 deferred_id=NULL, deferred_created_at=NULL, deferred_expires_at=NULL,
		    consecutive_failures = 0,
		    next_eligible_at = now() + make_interval(secs => CASE
		        WHEN $2 AND expansion_event_id IS DISTINCT FROM $5 THEN $3 * 0.75
		        ELSE $3 END),
		    updated_at = now(),
		    lease_token = NULL, lease_until = NULL,
		    expansion_after = CASE
		        WHEN NOT $2 OR (expansion_event_id = $5) THEN expansion_after
		        ELSE '' END,
		    expansion_done = CASE WHEN NOT $2 THEN expansion_done
		                          WHEN hop >= $6 THEN TRUE
		                          WHEN expansion_event_id = $5 THEN expansion_done
		                          ELSE FALSE END,
		    expansion_event_id = CASE WHEN $2 THEN $5 ELSE expansion_event_id END,
		    expansion_max_hops = CASE WHEN $2 AND expansion_event_id IS DISTINCT FROM $5 THEN $6 ELSE expansion_max_hops END
		WHERE pubkey = $1 AND lease_token = $4::uuid AND lease_until > statement_timestamp()
 AND (deferred_id IS NULL OR deferred_id=$5 OR EXISTS (
 SELECT FROM contact_lists_latest l WHERE l.pubkey=$1 AND l.event_id=$5 AND
 (l.created_at>deferred_created_at OR (l.created_at=deferred_created_at AND l.event_id<=deferred_id))))
	`, entry.Pubkey, found, max(0, cooldown.Seconds()), entry.Token, winner, maxHops)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrContactCrawlLeaseLost
	}
	return nil
}

// MarkContactListCrawlFailed keeps previously certified evidence and records
// the retry only for the current lease.
func (s *PostgresStore) MarkContactListCrawlFailed(ctx context.Context, entry ContactListCrawlEntry, retryAfter time.Duration, cause error) error {
	return markContactListCrawlFailed(ctx, s.pool, entry, retryAfter, cause)
}

func (a *LiveLifecycle) MarkContactListCrawlFailed(ctx context.Context, entry ContactListCrawlEntry, retryAfter time.Duration, cause error) error {
	return a.finishContactListClaim(ctx, entry, func(tx pgx.Tx) error {
		return markContactListCrawlFailed(ctx, tx, entry, retryAfter, cause)
	})
}

func (a *LiveLifecycle) finishContactListClaim(ctx context.Context, entry ContactListCrawlEntry, finish func(pgx.Tx) error) error {
	if entry.Lane != "first_import" && entry.Lane != "bounded_refresh" {
		return errors.New("serving crawler requires a scoped claim")
	}
	return pgx.BeginFunc(ctx, a.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '350ms'; SET LOCAL lock_timeout = '125ms'`); err != nil {
			return err
		}
		if err := FenceContactCrawl(ctx, tx, a.expected); err != nil {
			return err
		}
		return finish(tx)
	})
}

func markContactListCrawlFailed(ctx context.Context, q interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, entry ContactListCrawlEntry, retryAfter time.Duration, cause error) error {
	tag, err := q.Exec(ctx, `
		UPDATE contact_list_crawl
		SET last_error = $3,
		    next_eligible_at = now() + make_interval(secs =>
                CASE WHEN $3='resource_deferred' THEN 60 ELSE LEAST(GREATEST($2, CASE WHEN $3='no_candidate' AND $2>21600 THEN 7776000 ELSE 86400 END), $2 * (1 << LEAST(consecutive_failures, 4))) END),
            consecutive_failures = CASE WHEN $3='resource_deferred' THEN consecutive_failures ELSE LEAST(consecutive_failures + 1, 4) END,
		    updated_at = now(), lease_token = NULL, lease_until = NULL
		WHERE pubkey = $1 AND lease_token = $4::uuid AND lease_until > statement_timestamp()
	`, entry.Pubkey, max(0, retryAfter.Seconds()), trimContactCrawlError(cause), entry.Token)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrContactCrawlLeaseLost
	}
	return nil
}

func lockCrawlCapacity(ctx context.Context, tx pgx.Tx) (int, error) {
	var resident *int
	if err := tx.QueryRow(ctx, `SELECT resident_count FROM contact_list_crawl_cursor WHERE id = 1 FOR UPDATE`).Scan(&resident); err != nil {
		return 0, fmt.Errorf("lock contact-list crawl resident capacity: %w", err)
	}
	if resident != nil {
		return *resident, nil
	}
	var count int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM (SELECT 1 FROM contact_list_crawl LIMIT 1000001) resident`).Scan(&count); err != nil {
		return 0, fmt.Errorf("initialize contact-list crawl resident capacity: %w", err)
	}
	if count > 1000000 {
		return 0, fmt.Errorf("contact list crawl resident bootstrap exceeded its row budget")
	}
	return count, setCrawlResidentCount(ctx, tx, count)
}

func setCrawlResidentCount(ctx context.Context, tx pgx.Tx, count int) error {
	_, err := tx.Exec(ctx, `UPDATE contact_list_crawl_cursor SET resident_count = $1 WHERE id = 1`, count)
	return err
}

// enqueueCrawlTargets admits key-ordered candidates while preserving the
// unconsidered suffix. Existing rows take no capacity and may gain a shorter
// hop without moving their completed fetch deadline.
func enqueueCrawlTargets(ctx context.Context, tx pgx.Tx, pubkeys []string, hop, room int) (inserted, considered int, err error) {
	for _, key := range pubkeys {
		if !contactlist.ValidPubkey(key) {
			considered++
			continue
		}
		tag, err := tx.Exec(ctx, `
			UPDATE contact_list_crawl
			SET hop = $2,
			    expansion_done = CASE WHEN expansion_event_id IS NULL THEN expansion_done ELSE FALSE END,
			    expansion_after = CASE WHEN expansion_event_id IS NULL THEN expansion_after ELSE '' END
			WHERE pubkey = $1 AND hop > $2
		`, key, hop)
		if err != nil {
			return 0, 0, err
		}
		if tag.RowsAffected() == 0 {
			var exists bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM contact_list_crawl WHERE pubkey = $1)`, key).Scan(&exists); err != nil {
				return 0, 0, err
			}
			if !exists {
				if inserted >= room {
					break
				}
				if _, err := tx.Exec(ctx, `INSERT INTO contact_list_crawl (pubkey, hop) VALUES ($1, $2)`, key, hop); err != nil {
					return 0, 0, err
				}
				inserted++
			}
		}
		considered++
	}
	return inserted, considered, nil
}

// ContactListCrawlDueByHop counts a bounded oldest-due prefix, grouped by hop.
func (s *PostgresStore) ContactListCrawlDueByHop(ctx context.Context) (map[int]int, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	rows, err := s.pool.Query(ctx, `
		SELECT hop, COUNT(*)
		FROM (
			SELECT hop FROM contact_list_crawl WHERE next_eligible_at <= now()
			ORDER BY next_eligible_at, hop, pubkey LIMIT 1024
		) sample
		GROUP BY hop
	`)
	if err != nil {
		return nil, fmt.Errorf("count contact list crawl depth: %w", err)
	}
	defer rows.Close()
	out := make(map[int]int)
	for rows.Next() {
		var hop int
		var count int
		if err := rows.Scan(&hop, &count); err != nil {
			return nil, fmt.Errorf("scan contact list crawl depth: %w", err)
		}
		out[hop] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read contact list crawl depth: %w", err)
	}
	return out, nil
}

// LatestKind10002Raw returns the newest stored kind-10002 event for pubkey.
// A missing row is (nil, nil); callers fall back to the configured relays.
func (s *PostgresStore) LatestKind10002Raw(ctx context.Context, pubkey string) ([]byte, error) {
	return s.latestAuthorKindRaw(ctx, pubkey, 10002)
}

// LatestKind3Raw returns the newest stored kind-3 event for pubkey. A missing
// row is (nil, nil). Callers read the legacy relay map from its content when
// the author has no kind-10002 list.
func (s *PostgresStore) LatestKind3Raw(ctx context.Context, pubkey string) ([]byte, error) {
	return s.latestAuthorKindRaw(ctx, pubkey, 3)
}

func (s *PostgresStore) latestAuthorKindRaw(ctx context.Context, pubkey string, kind int) ([]byte, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	pubkey = strings.TrimSpace(pubkey)
	if pubkey == "" {
		return nil, nil
	}
	var raw string
	err := s.pool.QueryRow(ctx, `
		SELECT raw_json::text
		FROM events
		WHERE pubkey = $1 AND kind = $2 AND NOT relay_intel_deleted(pubkey,kind,'',id,created_at)
		ORDER BY created_at DESC, id ASC
		LIMIT 1
	`, pubkey, kind).Scan(&raw)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("load latest kind %d for %s: %w", kind, pubkey, err)
	}
	return []byte(raw), nil
}

func trimContactCrawlError(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	const maxLen = 500
	if len(msg) > maxLen {
		msg = msg[:maxLen]
	}
	return msg
}

// CheckContactListCrawl reconciles a verified relay candidate with the latest
// accepted raw event and canonical/projected winners in one statement. The
// runtime must recheck the same winner inside a fenced expansion transaction
// before allowing resumable expansion to act on this evidence.
func (s *PostgresStore) CheckContactListCrawl(ctx context.Context, author, eventID string) (string, error) {
	if s == nil || s.pool == nil {
		return "", fmt.Errorf("store is not initialized")
	}
	return checkContactCrawlWinner(ctx, s.pool, author, eventID)
}

type crawlWinnerReader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func checkContactCrawlWinner(ctx context.Context, db crawlWinnerReader, author, eventID string) (string, error) {
	var outcome string
	err := db.QueryRow(ctx, `
		SELECT CASE
			WHEN winner.verification_over_budget THEN 'verification_over_budget'
			WHEN $2 = '' AND NOT winner.has_history AND rs.event_id IS NULL AND c.event_id IS NULL THEN 'missing'
			WHEN $2 = '' THEN 'unconfirmed'
			WHEN winner.id IS NULL THEN 'not_accepted'
			WHEN winner.id <> $2 THEN
				CASE WHEN EXISTS (SELECT 1 FROM events WHERE id = $2 AND pubkey = $1 AND kind = 3
					AND NOT relay_intel_deleted($1, 3, '', id, created_at))
					THEN 'superseded' ELSE 'not_accepted' END
			WHEN rs.event_id IS DISTINCT FROM $2 OR c.event_id IS DISTINCT FROM $2 THEN 'projection_pending'
			ELSE 'current'
		END
		FROM (VALUES ($1::text)) AS source(pubkey)
	`+nostr.NewestAcceptedContactListSQL+`
		LEFT JOIN replaceable_state rs ON rs.pubkey = $1 AND rs.kind = 3 AND rs.d_tag = ''
		LEFT JOIN contact_lists_latest c ON c.pubkey = $1
	`, author, eventID).Scan(&outcome)
	if err != nil {
		return "", fmt.Errorf("check persisted contact-list winner: %w", err)
	}
	return outcome, nil
}
