package relayregistry

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

const baselineCapability = "registry_baseline"

// ClaimBaseline uses the same ownership row for both Registry and shared
// visits. It does not create a Manager attempt or consume an active budget.
func (s *Store) ClaimBaseline(ctx context.Context, selected RelayRecord, hold time.Duration) (string, error) {
	var token string
	err := s.pool.QueryRow(ctx, `
		WITH target AS MATERIALIZED (
		    SELECT url_key, normalized_url FROM relay_registry
		    WHERE url_key = $1 AND normalized_url = $2
		      AND last_probe_at IS NOT DISTINCT FROM $3
		      AND manual_policy <> 'blocked'
		    FOR UPDATE
		)
		INSERT INTO relay_probe_leases (
		    url_key, capability, host, worker_id, lease_token, expires_at
		)
		SELECT url_key, $4, normalized_url, $4, gen_random_uuid()::text,
		       clock_timestamp() + $5::interval
		FROM target
		ON CONFLICT (url_key, capability) DO UPDATE
		SET lease_token = EXCLUDED.lease_token, started_at = clock_timestamp(),
		    expires_at = EXCLUDED.expires_at
		WHERE relay_probe_leases.expires_at <= clock_timestamp()
		RETURNING lease_token
	`, selected.URLKey, selected.NormalizedURL, selected.LastProbeAt, baselineCapability, hold).Scan(&token)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return token, err
}

// ReleaseBaseline gives up an owned baseline when the shared dial cannot
// establish equivalent evidence. The standalone scheduler can retry normally.
func (s *Store) ReleaseBaseline(ctx context.Context, key, token string) error {
	_, err := s.pool.Exec(ctx, `
		DELETE FROM relay_probe_leases WHERE url_key = $1 AND capability = $2 AND lease_token = $3
	`, key, baselineCapability, token)
	return err
}

// FinishBaseline fences the original ownership and publishes the raw
// observation and Registry rollup in one transaction at its observation time.
// Registry rollup is also Manager's source for basic transport/read evidence.
func (s *Store) FinishBaseline(ctx context.Context, token string, obs ProbeObservation, status ProbeStatus) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	tag, err := tx.Exec(ctx, `
		UPDATE relay_registry
		SET last_probe_at = $3, last_probe_status = $4,
		    last_connect_ok = $5, last_subscribe_ok = $6, last_eose_ok = $7,
		    last_eose_success_at = CASE WHEN $7 THEN $3 ELSE last_eose_success_at END,
		    avg_connect_latency_ms = $8, avg_eose_latency_ms = $9,
		    probe_fail_rate = probe_fail_rate * 0.9 + CASE WHEN $4 = 'ok' THEN 0 ELSE 0.1 END,
		    updated_at = clock_timestamp()
		WHERE url_key = $1 AND (last_probe_at IS NULL OR last_probe_at < $3)
		  AND EXISTS (
		      SELECT 1 FROM relay_probe_leases
		      WHERE url_key = $1 AND capability = $10 AND lease_token = $2
		        AND expires_at > clock_timestamp()
		  )
	`, obs.URLKey, token, obs.ProbedAt, string(status), obs.ConnectOK, obs.SubscribeOK,
		obs.EOSEOK, obs.ConnectLatencyMs, obs.EOSELatencyMs, baselineCapability)
	if err != nil || tag.RowsAffected() == 0 {
		return false, err
	}
	if err := insertProbeObservation(ctx, tx, obs); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM relay_probe_leases WHERE url_key = $1 AND capability = $2 AND lease_token = $3
	`, obs.URLKey, baselineCapability, token); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}
