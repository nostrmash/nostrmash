// popular-relays-audit compares the two API rankings inside one read-only
// PostgreSQL snapshot. Output is CSV with the largest rank movers first.
package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/relayregistry"
)

const top = 25

type auditRow struct {
	key, url                          string
	oldRank, newRank                  int
	inRegistry                        bool
	oldCount                          int
	policy                            string
	storedPublic, storedIn, storedOut int
	storedDM                          int
	seenAt                            *time.Time
	in, out, public, dmOnly, legacy   int
	modernOrDM                        int
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn := os.Getenv("READONLY_DATABASE_URL")
	if dsn == "" {
		return fmt.Errorf("READONLY_DATABASE_URL is required")
	}
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SET LOCAL enable_nestloop = off"); err != nil {
		return err
	}
	var dbTime, statsAt time.Time
	err = tx.QueryRow(ctx, `
		SELECT transaction_timestamp(), computed_at FROM relay_intel_snapshot
		WHERE id AND popular_relays_computed_at = computed_at
	`).Scan(&dbTime, &statsAt)
	if err != nil {
		return fmt.Errorf("read current scoped snapshot: %w", err)
	}

	var dbTime, statsAt time.Time
	err = tx.QueryRow(ctx, `
		SELECT transaction_timestamp(), computed_at FROM relay_intel_snapshot
		WHERE id AND popular_relays_computed_at = computed_at
	`).Scan(&dbTime, &statsAt)
	if err != nil {
		return fmt.Errorf("read scoped statistics snapshot: %w", err)
	}

	rankedRows, err := tx.Query(ctx, `
		SELECT COALESCE(r.url_key, a.url_key), COALESCE(r.normalized_url, a.endpoint_url),
		       r.url_key IS NOT NULL, COALESCE(r.manual_policy, ''),
		       COALESCE(r.distinct_user_ref_count, 0), r.last_seen_at,
		       COALESCE(a.public_distinct_users, 0),
		       COALESCE(i.distinct_users, 0), COALESCE(o.distinct_users, 0), COALESCE(d.distinct_users, 0)
		FROM relay_registry r
		FULL JOIN (
		    SELECT * FROM relay_endpoint_adoption WHERE endpoint_type = 'nostr_relay'
		) a ON r.url_key = a.url_key
		LEFT JOIN relay_role_stats i ON i.url_key = a.url_key AND i.role = 'public_inbox'
		LEFT JOIN relay_role_stats o ON o.url_key = a.url_key AND o.role = 'public_outbox'
		LEFT JOIN relay_role_stats d ON d.url_key = a.url_key AND d.role = 'dm_inbox'
		WHERE COALESCE(r.distinct_user_ref_count, 0) >= 3 OR COALESCE(a.public_distinct_users, 0) >= 3
	`)
	if err != nil {
		return err
	}
	var old, current []*auditRow
	for rankedRows.Next() {
		row := new(auditRow)
		if err := rankedRows.Scan(&row.key, &row.url, &row.inRegistry, &row.policy, &row.oldCount,
			&row.seenAt, &row.storedPublic, &row.storedIn, &row.storedOut, &row.storedDM); err != nil {
			rankedRows.Close()
			return err
		}
		if row.policy == "blocked" || !relayregistry.CatalogRelayEligible(row.url) {
			continue
		}
		if row.oldCount >= 3 {
			old = append(old, row)
		}
		if row.storedPublic >= 3 {
			current = append(current, row)
		}
	}
	rankedRows.Close()
	if err := rankedRows.Err(); err != nil {
		return err
	}
	order(old, func(row *auditRow) *int { return &row.oldRank }, func(row *auditRow) int { return row.oldCount })
	order(current, func(row *auditRow) *int { return &row.newRank }, func(row *auditRow) int { return row.storedPublic })

	report := map[string]*auditRow{}
	for _, rows := range [][]*auditRow{old, current} {
		for _, row := range rows[:min(top, len(rows))] {
			report[row.key] = row
		}
	}
	keys := make([]string, 0, len(report))
	for key := range report {
		keys = append(keys, key)
	}
	live, err := tx.Query(ctx, `
		WITH per_account AS (
		    SELECT url_key, pubkey,
		           bool_or(role = 'public_inbox') AS inbox,
		           bool_or(role = 'public_outbox') AS outbox,
		           bool_or(role = 'dm_inbox') AS dm,
		           bool_or(role IN ('public_inbox', 'public_outbox') AND declaration_source = 'legacy') AS legacy,
		           bool_or(role IN ('public_inbox', 'public_outbox') AND declaration_source = 'modern') AS modern
		    FROM relay_effective_memberships
		    WHERE url_key = ANY($1) AND public_safe AND endpoint_url <> ''
		      AND role IN ('public_inbox', 'public_outbox', 'dm_inbox')
		      AND pubkey NOT IN (SELECT pubkey FROM relay_probe_identities)
		    GROUP BY url_key, pubkey
		)
		SELECT url_key, count(*) FILTER (WHERE inbox), count(*) FILTER (WHERE outbox),
		       count(*) FILTER (WHERE inbox OR outbox), count(*) FILTER (WHERE dm AND NOT (inbox OR outbox)),
		       count(*) FILTER (WHERE legacy), count(*) FILTER (WHERE modern OR dm)
		FROM per_account GROUP BY url_key
	`, keys)
	if err != nil {
		return err
	}
	var key string
	var breakdown auditRow
	_, err = pgx.ForEachRow(live, []any{&key, &breakdown.in, &breakdown.out, &breakdown.public,
		&breakdown.dmOnly, &breakdown.legacy, &breakdown.modernOrDM}, func() error {
		row := report[key]
		row.in, row.out, row.public = breakdown.in, breakdown.out, breakdown.public
		row.dmOnly, row.legacy, row.modernOrDM = breakdown.dmOnly, breakdown.legacy, breakdown.modernOrDM
		return nil
	})
	if err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}

	rows := make([]*auditRow, 0, len(report))
	for _, row := range report {
		rows = append(rows, row)
	}
	delta := func(row *auditRow) int {
		oldRank, newRank := row.oldRank, row.newRank
		if oldRank == 0 {
			oldRank = len(old) + 1
		}
		if newRank == 0 {
			newRank = len(current) + 1
		}
		return max(oldRank-newRank, newRank-oldRank)
	}
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if delta(a) != delta(b) {
			return delta(a) > delta(b)
		}
		return a.url < b.url
	})
	fmt.Fprintf(os.Stderr, "DB snapshot %s; scoped statistics %s; eligible endpoints old=%d new=%d\n",
		dbTime.Format(time.RFC3339), statsAt.Format(time.RFC3339), len(old), len(current))
	out := csv.NewWriter(os.Stdout)
	if err := out.Write([]string{"url", "old_rank", "old_count", "new_rank", "new_count", "snapshot_inbox",
		"snapshot_outbox", "snapshot_dm", "current_inbox", "current_outbox", "current_public_union",
		"current_dm_only", "current_legacy_public", "current_modern_public_or_dm", "in_registry", "registry_last_seen_at"}); err != nil {
		return err
	}
	number := strconv.Itoa
	for _, row := range rows {
		seenAt := ""
		if row.seenAt != nil {
			seenAt = row.seenAt.UTC().Format(time.RFC3339)
		}
		if err := out.Write([]string{row.url, rankString(row.oldRank), number(row.oldCount), rankString(row.newRank),
			number(row.storedPublic), number(row.storedIn), number(row.storedOut), number(row.storedDM), number(row.in),
			number(row.out), number(row.public), number(row.dmOnly), number(row.legacy), number(row.modernOrDM),
			strconv.FormatBool(row.inRegistry), seenAt}); err != nil {
			return err
		}
	}
	out.Flush()
	return out.Error()
}

func rankString(rank int) string {
	if rank == 0 {
		return ""
	}
	return strconv.Itoa(rank)
}

func order(rows []*auditRow, field func(*auditRow) *int, count func(*auditRow) int) {
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if count(a) != count(b) {
			return count(a) > count(b)
		}
		return a.url < b.url
	})
	for i, row := range rows {
		*field(row) = i + 1
	}
}
