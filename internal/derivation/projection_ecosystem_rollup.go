package derivation

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
)

// ErrEcosystemDailyBusy means another worker is already publishing daily data.
var ErrEcosystemDailyBusy = errors.New("ecosystem daily publication in progress")

// RefreshEcosystemDailyRollup publishes yesterday once, including sightings
// available when the transaction runs. A committed day is immutable on later
// refreshes, even if additional sightings subsequently arrive.
func (h *Handlers) RefreshEcosystemDailyRollup(ctx context.Context) error {
	return h.RefreshEcosystemDailyRollupAt(ctx, time.Now())
}

// RefreshEcosystemDailyRollupAt pins the scheduler tick and computes only its
// preceding UTC day.
func (h *Handlers) RefreshEcosystemDailyRollupAt(ctx context.Context, tick time.Time) error {
	return h.refreshEcosystemDay(ctx, tick.UTC().AddDate(0, 0, -1))
}

func (h *Handlers) refreshEcosystemDay(ctx context.Context, utcDay time.Time) error {
	if h == nil || h.pool == nil {
		return fmt.Errorf("handlers are not initialized")
	}
	day := utcDay.UTC().Format(time.DateOnly)
	return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '90s'; SET LOCAL TIME ZONE 'UTC'`); err != nil {
			return err
		}
		var locked bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtext('nostrmash-ecosystem-daily'))`).Scan(&locked); err != nil {
			return err
		}
		if !locked {
			return ErrEcosystemDailyBusy
		}
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM ecosystem_daily_rollup WHERE day = $1::date)`, day).Scan(&exists); err != nil {
			return fmt.Errorf("check ecosystem rollup marker: %w", err)
		}
		if exists {
			return nil
		}
		if err := lifecycle.BindServingTransaction(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, dailyPropagationSQL, day); err != nil {
			return fmt.Errorf("rollup relay propagation: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO relay_overlap_daily (day, relay_a, relay_b, shared_events)
			SELECT $1::date, a.relay_url, b.relay_url, count(*)::bigint
			FROM event_relays a
			JOIN event_relays b
			  ON b.event_id = a.event_id
			 AND b.relay_url > a.relay_url
			JOIN events overlap_event ON overlap_event.id = a.event_id
			WHERE a.seen_at >= $1::date
			  AND NOT EXISTS (
			      SELECT 1 FROM relay_probe_identities spi
			      WHERE spi.pubkey = overlap_event.pubkey
			        AND (spi.expires_at IS NULL OR spi.expires_at > now())
			  )
			  AND a.seen_at < $1::date + interval '1 day'
			  AND b.seen_at >= $1::date
			  AND b.seen_at < $1::date + interval '1 day'
			  AND EXISTS (
			      SELECT 1 FROM relay_registry ra
			      WHERE ra.normalized_url = a.relay_url
			        AND ra.admission_state IN ('active', 'pinned', 'probation')
			  )
			  AND EXISTS (
			      SELECT 1 FROM relay_registry rb
			      WHERE rb.normalized_url = b.relay_url
			        AND rb.admission_state IN ('active', 'pinned', 'probation')
			  )
			GROUP BY a.relay_url, b.relay_url
			ON CONFLICT (day, relay_a, relay_b) DO UPDATE
			SET shared_events = EXCLUDED.shared_events
		`, day); err != nil {
			return fmt.Errorf("rollup relay overlap: %w", err)
		}
		if err := refreshAnalyticsRollupTx(ctx, tx, day); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM group_author_daily WHERE day < (now() AT TIME ZONE 'utc')::date - 35`); err != nil {
			return fmt.Errorf("prune group authors: %w", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM live_chat_author_daily WHERE day < (now() AT TIME ZONE 'utc')::date - 35`); err != nil {
			return fmt.Errorf("prune live chat authors: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			DELETE FROM groups_latest g
			WHERE g.updated_at < now() - interval '60 days'
			  AND NOT EXISTS (
			      SELECT 1 FROM group_messages m
			      WHERE m.relay_url = g.relay_url AND m.group_id = g.group_id
			        AND m.created_at >= extract(epoch FROM now() - interval '60 days')::bigint
			  )
		`); err != nil {
			return fmt.Errorf("prune idle groups: %w", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM kind_census_events WHERE seen_day < (now() AT TIME ZONE 'utc')::date - 35`); err != nil {
			return fmt.Errorf("prune kind census: %w", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM kind_author_daily WHERE day < (now() AT TIME ZONE 'utc')::date - 35`); err != nil {
			return fmt.Errorf("prune kind authors: %w", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM client_author_daily WHERE day < (now() AT TIME ZONE 'utc')::date - 35`); err != nil {
			return fmt.Errorf("prune client authors: %w", err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM zap_participant_daily WHERE day < (now() AT TIME ZONE 'utc')::date - 35`); err != nil {
			return fmt.Errorf("prune zap participants: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO ecosystem_daily_rollup (day) VALUES ($1::date)
		`, day); err != nil {
			return fmt.Errorf("publish ecosystem rollup marker: %w", err)
		}
		return nil
	})
}

// EcosystemDailyPublication reads the durable day watermark and whether the
// preceding UTC day has a marker, including days with no eligible sightings.
func (h *Handlers) EcosystemDailyPublication(ctx context.Context, tick time.Time) (time.Time, bool, error) {
	if h == nil || h.pool == nil {
		return time.Time{}, false, fmt.Errorf("handlers are not initialized")
	}
	var latest *time.Time
	var complete bool
	day := tick.UTC().AddDate(0, 0, -1).Format(time.DateOnly)
	err := h.pool.QueryRow(ctx, `
		SELECT (SELECT max(day)::timestamp AT TIME ZONE 'UTC' FROM ecosystem_daily_rollup),
		       EXISTS (SELECT 1 FROM ecosystem_daily_rollup WHERE day = $1::date)
	`, day).Scan(&latest, &complete)
	if latest == nil {
		return time.Time{}, complete, err
	}
	return *latest, complete, err
}

// Attach the histogram once per relay, after the per-sighting aggregation.
const dailyPropagationSQL = `
INSERT INTO relay_propagation_daily (
	day, relay_url, events_seen, first_seen_count, exclusive_count,
	latency_p50_ms, latency_p90_ms, future_dated_count, untrusted_event_share, kind_mix
)
WITH propagation AS (
	SELECT
		$1::date AS day,
		er.relay_url,
		count(*)::bigint AS events_seen,
		count(*) FILTER (WHERE er.is_first_seen)::bigint AS first_seen_count,
		count(*) FILTER (WHERE per_event.relay_n = 1)::bigint AS exclusive_count,
		COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY lat.latency_ms) FILTER (WHERE lat.latency_ms BETWEEN 0 AND 86400000), 0) AS latency_p50_ms,
		COALESCE(percentile_cont(0.9) WITHIN GROUP (ORDER BY lat.latency_ms) FILTER (WHERE lat.latency_ms BETWEEN 0 AND 86400000), 0) AS latency_p90_ms,
		count(*) FILTER (WHERE lat.latency_ms < 0)::bigint AS future_dated_count,
		CASE
			WHEN NOT EXISTS (SELECT 1 FROM trust_graph_snapshot) THEN NULL
			ELSE count(*) FILTER (WHERE ts.pubkey IS NULL)::double precision / NULLIF(count(*), 0)
		END AS untrusted_event_share
	FROM event_relays er
	JOIN events e ON e.id = er.event_id
	JOIN (
		SELECT event_id, count(*)::bigint AS relay_n
		FROM event_relays
		WHERE seen_at >= $1::date AND seen_at < $1::date + interval '1 day'
		GROUP BY event_id
	) per_event ON per_event.event_id = er.event_id
	CROSS JOIN LATERAL (
		SELECT (EXTRACT(EPOCH FROM (er.seen_at - to_timestamp(e.created_at))) * 1000)::double precision AS latency_ms
	) lat
	LEFT JOIN trust_graph_snapshot ts ON ts.pubkey = e.pubkey
	WHERE er.seen_at >= $1::date AND er.seen_at < $1::date + interval '1 day'
	  AND NOT EXISTS (
	      SELECT 1 FROM relay_probe_identities spi
	      WHERE spi.pubkey = e.pubkey
	        AND (spi.expires_at IS NULL OR spi.expires_at > now())
	  )
	GROUP BY er.relay_url
), kind_mix AS (
	SELECT per_kind.relay_url, jsonb_object_agg(per_kind.kind::text, per_kind.n) AS mix
	FROM (
		SELECT er2.relay_url, e2.kind, count(*)::bigint AS n
		FROM event_relays er2
		JOIN events e2 ON e2.id = er2.event_id
		WHERE er2.seen_at >= $1::date
		  AND er2.seen_at < $1::date + interval '1 day'
		  AND NOT EXISTS (
		      SELECT 1 FROM relay_probe_identities spi
		      WHERE spi.pubkey = e2.pubkey
		        AND (spi.expires_at IS NULL OR spi.expires_at > now())
		  )
		GROUP BY er2.relay_url, e2.kind
	) per_kind
	GROUP BY per_kind.relay_url
)
SELECT p.day, p.relay_url, p.events_seen, p.first_seen_count, p.exclusive_count,
       p.latency_p50_ms, p.latency_p90_ms, p.future_dated_count, p.untrusted_event_share,
       COALESCE(kind_mix.mix, '{}'::jsonb)
FROM propagation p
LEFT JOIN kind_mix USING (relay_url)
ON CONFLICT (day, relay_url) DO UPDATE
SET events_seen = EXCLUDED.events_seen,
    first_seen_count = EXCLUDED.first_seen_count,
    exclusive_count = EXCLUDED.exclusive_count,
    latency_p50_ms = EXCLUDED.latency_p50_ms,
    latency_p90_ms = EXCLUDED.latency_p90_ms,
    future_dated_count = EXCLUDED.future_dated_count,
    untrusted_event_share = EXCLUDED.untrusted_event_share,
    kind_mix = EXCLUDED.kind_mix
`
