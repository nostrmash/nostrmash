package derivation

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nostrmash/nostrmash/internal/lifecycle"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/nostr"
)

// Each representative event and its token occupy the same position. Metadata
// events for one author share ownership and are acknowledged together.
type meiliClaim struct {
	ids, tokens []string
	picked      int
	profiles    bool
}

const noteClaimSQL = `
    WITH picked AS (
        SELECT event_id
        FROM pending_meilisearch_syncs
        WHERE kind IN (` + nostr.IndexedNoteKindsSQL + `)
          AND (claim_until IS NULL OR claim_until <= now())
        ORDER BY marked_at, event_id
        LIMIT $1 FOR UPDATE SKIP LOCKED
    )
    UPDATE pending_meilisearch_syncs p
    SET claim_token = gen_random_uuid()::text,
        claim_until = statement_timestamp() + make_interval(secs => $2),
        remarked = false
    FROM picked
    WHERE p.event_id = picked.event_id
    RETURNING p.event_id, p.claim_token, 1`

const profileClaimSQL = `
    WITH busy AS MATERIALIZED (
        SELECT DISTINCT e.pubkey
        FROM pending_meilisearch_syncs p
        JOIN events e ON e.id = p.event_id
        WHERE p.kind = 0 AND p.claim_token IS NOT NULL AND p.claim_until > now()
    ), picked AS MATERIALIZED (
        SELECT p.event_id, e.pubkey
        FROM pending_meilisearch_syncs p
        JOIN events e ON e.id = p.event_id
        WHERE p.kind = 0 AND (p.claim_until IS NULL OR p.claim_until <= now())
          AND NOT EXISTS (SELECT 1 FROM busy WHERE busy.pubkey = e.pubkey)
        ORDER BY p.marked_at, p.event_id
        LIMIT $1 FOR UPDATE OF p SKIP LOCKED
    ), authors AS MATERIALIZED (
        SELECT pubkey, min(event_id) AS representative, count(*) AS picked_count,
               gen_random_uuid()::text AS token
        FROM picked
        GROUP BY pubkey
    ), members AS (
        SELECT p.event_id, a.token
        FROM authors a
        JOIN events e ON e.pubkey = a.pubkey AND e.kind = 0
        JOIN pending_meilisearch_syncs p ON p.event_id = e.id
        WHERE p.kind = 0 AND (p.claim_until IS NULL OR p.claim_until <= now())
        FOR UPDATE OF p SKIP LOCKED
    ), held AS (
        UPDATE pending_meilisearch_syncs p
        SET claim_token = m.token,
            claim_until = statement_timestamp() + make_interval(secs => $2),
            remarked = false
        FROM members m
        WHERE p.event_id = m.event_id
        RETURNING p.event_id
    )
    SELECT a.representative, a.token, a.picked_count
    FROM authors a JOIN held ON held.event_id = a.representative`

func (h *Handlers) claimPendingMeilisearchSyncs(ctx context.Context, limit int, target meiliClaimTarget) (meiliClaim, error) {
	if target == meiliClaimOldest {
		var kind int
		err := h.pool.QueryRow(ctx, `SELECT kind FROM pending_meilisearch_syncs
        WHERE claim_until IS NULL OR claim_until <= now()
        ORDER BY marked_at, event_id LIMIT 1`).Scan(&kind)
		if errors.Is(err, pgx.ErrNoRows) {
			return meiliClaim{}, nil
		}
		if err != nil {
			return meiliClaim{}, fmt.Errorf("peek pending meilisearch kind: %w", err)
		}
		if kind == 0 {
			target = meiliClaimProfiles
		} else {
			target = meiliClaimNotes
		}
	}
	tx, err := lifecycle.BeginServingTx(ctx, h.pool)
	if err != nil {
		return meiliClaim{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	stmt := noteClaimSQL
	if target == meiliClaimProfiles {
		// Serialize only the short database claim. A new metadata event must
		// see any live claim on its author before starting another publication.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext(current_schema()),hashtext('meilisearch_profile_claim'))`); err != nil {
			return meiliClaim{}, err
		}
		stmt = profileClaimSQL
	}
	deadline, _ := ctx.Deadline()
	// The extra minute covers acknowledgement and clock resolution. Use a
	// duration against the database clock so host clock offsets are irrelevant.
	rows, err := tx.Query(ctx, stmt, limit, (time.Until(deadline) + time.Minute).Seconds())
	if err != nil {
		return meiliClaim{}, fmt.Errorf("claim pending meilisearch syncs: %w", err)
	}
	defer rows.Close()
	claim := meiliClaim{profiles: target == meiliClaimProfiles}
	for rows.Next() {
		var id, token string
		var picked int
		if err := rows.Scan(&id, &token, &picked); err != nil {
			return meiliClaim{}, err
		}
		claim.ids = append(claim.ids, id)
		claim.tokens = append(claim.tokens, token)
		claim.picked += picked
	}
	if err := rows.Err(); err != nil {
		return meiliClaim{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return meiliClaim{}, err
	}
	return claim, nil
}

func (h *Handlers) finishMeilisearchClaim(parent context.Context, claim meiliClaim, completed []string, rotateFailed bool) error {
	// Cancellation of a worker also cancels its batch. Release immediately when
	// possible. If the database is down, a later worker recovers the expired lease.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
	defer cancel()
	tx, err := lifecycle.BeginServingTx(ctx, h.pool)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if len(completed) > 0 {
		deleteSQL := `DELETE FROM pending_meilisearch_syncs p
            WHERE p.claim_token = ANY($1::text[]) AND NOT p.remarked`
		args := []any{completed}
		if claim.profiles {
			// If retention removed the representative, SyncEventsBatch may
			// have skipped the author. Retire that obsolete row, but retry
			// its siblings with a surviving representative.
			deleteSQL += ` AND (p.event_id = ANY($2::text[]) OR p.claim_token IN (
                SELECT representative.token FROM unnest($2::text[], $3::text[]) AS representative(id, token)
                JOIN events e ON e.id = representative.id
            ))`
			args = append(args, claim.ids, claim.tokens)
		}
		if _, err := tx.Exec(ctx, deleteSQL, args...); err != nil {
			return err
		}
	}
	// Preserve the timestamp of a newer mark. Move failed work behind other
	// waiting entries. Both statements fence off a superseded owner by token.
	if _, err := tx.Exec(ctx, `UPDATE pending_meilisearch_syncs
   SET claim_token=NULL,claim_until=NULL,remarked=false,
       marked_at=CASE WHEN $2 AND NOT remarked THEN now() ELSE marked_at END
   WHERE claim_token=ANY($1::text[])`, claim.tokens, rotateFailed); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
