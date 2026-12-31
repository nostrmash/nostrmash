package derivation

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

func (h *Handlers) projectFollowNotifications(ctx context.Context, author, eventID string, createdAt int64) error {
	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		WITH gains AS MATERIALIZED (
			SELECT followed_pubkey, '1:' || followed_pubkey || ':' || $3 AS dedupe_key
			FROM follower_gain_events
			WHERE follower_pubkey = $1 AND gained_at = $2 AND followed_pubkey <> $1
			  AND (
			    source_event_id IS NULL
			    OR (source_event_id = $3 AND gained_at >= EXTRACT(epoch FROM now() - interval '7 days')::bigint)
			  )
		), eligible AS MATERIALIZED (
			SELECT followed_pubkey, sha256(convert_to(dedupe_key, 'UTF8')) AS fingerprint
			FROM gains g
			WHERE NOT EXISTS (SELECT 1 FROM primal_notifications n WHERE n.dedupe_key = g.dedupe_key)
		), claimed AS (
			INSERT INTO follow_notification_receipts SELECT fingerprint FROM eligible ORDER BY fingerprint
			ON CONFLICT DO NOTHING RETURNING fingerprint
		)
		-- A low estimate on a new author makes a nested loop over two
        -- materialized sets quadratic. Group once by the receipt key.
        SELECT min(followed_pubkey) AS recipient
        FROM (
            SELECT fingerprint,followed_pubkey,false AS won FROM eligible
            UNION ALL
            SELECT fingerprint,NULL::text,true FROM claimed
        ) joined
        GROUP BY fingerprint HAVING bool_or(won)
        ORDER BY recipient
	`, author, createdAt, eventID)
	if err != nil {
		return fmt.Errorf("claim follow notifications: %w", err)
	}
	recipients, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	if len(recipients) > 0 {
		// Exclusive mark-as-read locks use the same namespace and stripes. Shared
		// locks let different follow writers proceed together. Bound lock usage
		// even for very large contact lists and check seen in a fresh snapshot.
		if _, err := tx.Exec(ctx, `
			SELECT pg_advisory_xact_lock_shared(15701, stripe)
			FROM (SELECT DISTINCT hashtext(pubkey) & 255 AS stripe
			      FROM unnest($1::text[]) pubkey ORDER BY stripe) stripes
		`, recipients); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO primal_notification_counts (pubkey, type, cnt)
			SELECT r.pubkey, 1, 1 FROM unnest($1::text[]) AS r(pubkey)
			WHERE NOT EXISTS (SELECT 1 FROM primal_notifications_seen s
			                  WHERE s.pubkey = r.pubkey AND s.seen_until >= $2)
			ORDER BY r.pubkey
			ON CONFLICT (pubkey, type) DO UPDATE SET cnt = primal_notification_counts.cnt + 1
		`, recipients, createdAt); err != nil {
			return fmt.Errorf("increment follow notification counts: %w", err)
		}
	}
	return tx.Commit(ctx)
}
