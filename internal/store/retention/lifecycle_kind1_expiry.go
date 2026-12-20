package retention

import (
	"context"
	_ "embed"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

//go:embed lifecycle_kind1_expiry.sql
var kind1ExpirySQL string

// Kind1ExpiryInstallSQL renders the DBA operation with the same dependency
// checks used by the read-only preview. Rendering does not install or run it.
func Kind1ExpiryInstallSQL() string {
	return strings.Replace(kind1ExpirySQL, "/* KIND1_SHARED_DEPENDENCIES */", lifecyclePreviewChecksSQL, 1)
}

// Kind1ExpiryFrontierUpgradeSQL renders the single-function update for an
// already installed, dormant actor. The exact predecessor is checked before
// replacement so an unrelated authority change cannot be overwritten.
func Kind1ExpiryFrontierUpgradeSQL() (string, error) {
	const signature = "CREATE FUNCTION lifecycle_expiry.expire_kind1_page("
	_, tail, found := strings.Cut(Kind1ExpiryInstallSQL(), signature)
	if !found {
		return "", errors.New("the expiry actor definition is missing")
	}
	definition, _, found := strings.Cut(tail, "\nEND $$;")
	if !found {
		return "", errors.New("the expiry actor definition has no terminator")
	}
	return `\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog, public, pg_temp;
SET LOCAL lock_timeout = '1s';
SET LOCAL statement_timeout = '10s';
LOCK TABLE lifecycle_expiry.kind1_tickets IN ACCESS EXCLUSIVE MODE NOWAIT;
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='nostrmash_lifecycle_expirer' AND NOT rolcanlogin)
        OR EXISTS (SELECT FROM lifecycle_expiry.kind1_tickets)
        OR NOT EXISTS (SELECT FROM public.lifecycle_policy_state WHERE singleton AND canonical_closed_before=0)
        OR NOT EXISTS (
            SELECT FROM pg_proc WHERE oid='lifecycle_expiry.expire_kind1_page(uuid)'::regprocedure
            AND encode(sha256(convert_to(prosrc,'UTF8')),'hex') IN (
                'e7bd205aed44cc89cf9fad82566435c938c7c751fc0fb160c06c624b84c4e144',
                '31776eeda30b9ccb7995634ce9573a8fff2ad130c922f9da109ea765d9172476',
                '17414fe3f90fa6b4305adb2eddbde9ef856b3968bd6a9d9ca9500e56fd788605'
            )
        ) THEN
        RAISE EXCEPTION 'the exact dormant expiry actor and empty state are required';
    END IF;
END $$;
CREATE OR REPLACE FUNCTION lifecycle_expiry.expire_kind1_page(` +
		definition + "\nEND $$;\nCOMMIT;\n", nil
}

type Kind1ExpiryPage struct {
	Generation       uint64            `json:"generation"`
	Digest           string            `json:"digest"`
	AsOf             time.Time         `json:"as_of"`
	Cutoff           time.Time         `json:"cutoff"`
	ExpectedFrontier int64             `json:"expected_frontier"`
	EvidenceReceipts []int64           `json:"evidence_receipts"`
	PayloadByID      map[string]string `json:"payload_sha256_by_id"`
	Scanned          int               `json:"scanned"`
	PayloadBytes     int64             `json:"payload_bytes"`
	Next             LifecycleCursor   `json:"next"`
	PageFull         bool              `json:"page_full"`
}

// PreviewKind1ExpiryPage returns a proposed manifest without creating a
// ticket. The owner still verifies its signed archive and resource limits.
func (s *Retention) PreviewKind1ExpiryPage(ctx context.Context, req LifecyclePreviewRequest) (Kind1ExpiryPage, error) {
	page := Kind1ExpiryPage{Generation: req.Generation, Digest: req.EvidenceDigest, AsOf: req.AsOf,
		PayloadByID: make(map[string]string)}
	if s == nil || s.pool == nil || !req.ActiveEvidence || req.Days != 90 || req.AsOf.After(time.Now()) {
		return page, errors.New("the canary preview requires a past cutoff and the active 90-day policy with signed custody")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		if err := GuardLifecycleTransaction(ctx, tx); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT s.canonical_closed_before FROM lifecycle_policy_state s
			JOIN lifecycle_policy_generations g ON g.generation=s.active_generation AND g.digest=s.active_digest
			WHERE s.singleton AND s.active_generation=$1 AND s.active_digest=$2
			  AND g.effective_policy->>'preset'='balanced'
			  AND g.effective_policy->'retention'->'canonical_background'->>'mode'='finite'
			  AND g.effective_policy->'retention'->'canonical_background'->>'days'='90'
			  AND to_regclass('lifecycle_expiry.unobserved_references') IS NOT NULL
			  AND EXISTS (SELECT FROM historical_effect_scope WHERE authority_from <= (statement_timestamp() AT TIME ZONE 'UTC')::date AND NOT prune_sealed)`,
			req.Generation, req.EvidenceDigest).Scan(&page.ExpectedFrontier); err != nil {
			return err
		}
		candidates, cutoff, err := ScanLifecycleCandidates(ctx, tx, req)
		if err != nil {
			return err
		}
		page.Cutoff, page.Next = cutoff, req.After
		page.PageFull = len(candidates) == req.Limit
		page.EvidenceReceipts, err = readCustodyReceipts(ctx, tx, req.Generation, req.EvidenceDigest, cutoff, true)
		if err != nil {
			return err
		}
		ids := make([]string, 0, min(len(candidates), 32))
		for _, row := range candidates {
			page.Scanned++
			page.Next = row.Cursor
			if len(row.Reasons) == 0 && time.Unix(row.CreatedAt, 0).Before(cutoff) && row.Cursor.FirstSeenAt.Before(cutoff) {
				ids = append(ids, row.Cursor.ID)

				if len(ids) == cap(ids) {
					page.PageFull = page.PageFull || page.Scanned < len(candidates)
					break
				}
			}
		}
		if len(ids) == 0 {
			return nil
		}
		rows, err := tx.Query(ctx, `SELECT id,encode(sha256(convert_to(raw_json::text,'UTF8')),'hex'),octet_length(convert_to(raw_json::text,'UTF8'))
			FROM events WHERE id=ANY($1)`, ids)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id, hash string
			var size int64
			if err := rows.Scan(&id, &hash, &size); err != nil {
				return err
			}
			page.PayloadBytes += size
			page.PayloadByID[id] = hash
		}
		return rows.Err()
	})
	return page, err
}
