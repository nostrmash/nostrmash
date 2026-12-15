package relayintel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

// ErrStatsBusy means another worker already holds the statistics refresh lock.
var ErrStatsBusy = errors.New("relay intelligence statistics refresh is already running")

// ErrStatsFresh means another worker completed a refresh inside the interval.
var ErrStatsFresh = errors.New("relay intelligence statistics were refreshed recently")

// RefreshStats rebuilds role aggregates from relay_role_memberships.
// A positive minInterval skips the rebuild when the shared snapshot is newer than that.
// A non-positive interval forces the rebuild. excludePubkey drops one extra probe identity.
func RefreshStats(ctx context.Context, pool *pgxpool.Pool, excludePubkey string, minInterval time.Duration) (err error) {
	phase := "setup"
	defer func() {
		if err != nil && ctx.Err() == nil && !errors.Is(err, ErrStatsBusy) && !errors.Is(err, ErrStatsFresh) {
			metrics.IncRelayIntelStatsRefreshFailure(phase)
		}
	}()
	if pool == nil {
		return fmt.Errorf("pool is required")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtext('nostrmash-relay-intel-stats'))`).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return ErrStatsBusy
	}
	if minInterval > 0 {
		var computed time.Time
		var failedAt *time.Time
		err := tx.QueryRow(ctx, `SELECT computed_at, last_failure_at FROM relay_intel_snapshot WHERE id AND popular_relays_computed_at = computed_at`).Scan(&computed, &failedAt)
		if err == nil && time.Since(computed) < minInterval && (failedAt == nil || !failedAt.After(computed)) {
			return ErrStatsFresh
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
	}
	// The planner can underestimate the effective memberships and repeatedly scan
	// the deletion tables in a nested-loop anti join. Favor set-based joins for
	// this bulk refresh and give it longer than the interactive query timeout.
	// Both settings are restored when this transaction ends.
	if _, err := tx.Exec(ctx, `
		SET LOCAL enable_nestloop = off;
		SET LOCAL statement_timeout = '2min';
	`); err != nil {
		return fmt.Errorf("set relay statistics transaction options: %w", err)
	}
	started := time.Now()

	phase = "memberships"
	// Stage the same rows as relay_effective_memberships, but scan
	// relay_role_memberships once. Reading the view lets the planner walk
	// that index in an order that does not finish inside the statement timeout.
	if err := stageRelayStatsInput(ctx, tx, excludePubkey); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `ANALYZE pg_temp.relay_stats_input`); err != nil {
		return fmt.Errorf("analyze staged relay memberships: %w", err)
	}

	phase = "rankings"
	if _, err := tx.Exec(ctx, `DELETE FROM relay_role_stats`); err != nil {
		return fmt.Errorf("clear relay role stats: %w", err)
	}
	if _, err := tx.Exec(ctx, refreshRankingsSQL); err != nil {
		return fmt.Errorf("insert relay role stats: %w", err)
	}
	phase = "adoption"
	if _, err := tx.Exec(ctx, `DELETE FROM relay_endpoint_adoption`); err != nil {
		return fmt.Errorf("clear endpoint adoption: %w", err)
	}
	if _, err := tx.Exec(ctx, refreshAdoptionSQL, RoleBlocked, RolePublicInbox, RolePublicOutbox); err != nil {
		return fmt.Errorf("insert endpoint adoption: %w", err)
	}
	phase = "history"
	if _, err := tx.Exec(ctx, `
		INSERT INTO relay_role_adoption_daily (day, url_key, role, distinct_users)
		SELECT CURRENT_DATE, url_key, role, distinct_users
		FROM (
			SELECT url_key, role, distinct_users,
			       row_number() OVER (PARTITION BY role ORDER BY distinct_users DESC, url_key) AS n
			FROM relay_role_stats
		) ranked
		WHERE n <= 200
		ON CONFLICT (day, url_key, role) DO UPDATE
		SET distinct_users = EXCLUDED.distinct_users
	`); err != nil {
		return fmt.Errorf("upsert adoption daily: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE relay_role_stats stats
		SET net_user_delta_7d = stats.distinct_users - COALESCE(past.distinct_users, stats.distinct_users)
		FROM (
			SELECT url_key, role, distinct_users
			FROM relay_role_adoption_daily
			WHERE day = CURRENT_DATE - 7
		) past
		WHERE past.url_key = stats.url_key AND past.role = stats.role
	`); err != nil {
		return fmt.Errorf("update adoption delta: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM relay_role_adoption_daily WHERE day < CURRENT_DATE - 30
	`); err != nil {
		return fmt.Errorf("prune adoption daily: %w", err)
	}

	phase = "snapshot"
	kindCounts := map[string]int64{}
	rows, err := tx.Query(ctx, `
		SELECT source_kind::text, count(*)
		FROM relay_config_heads
		GROUP BY source_kind
	`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var kind string
		var count int64
		if err := rows.Scan(&kind, &count); err != nil {
			rows.Close()
			return err
		}
		kindCounts[kind] = count
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	phase = "declarers"
	roleCounts := map[string]int64{}
	rows, err = tx.Query(ctx, refreshDeclarersSQL)
	if err != nil {
		return err
	}
	for rows.Next() {
		var role string
		var count int64
		if err := rows.Scan(&role, &count); err != nil {
			rows.Close()
			return err
		}
		roleCounts[role] = count
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	phase = "snapshot"
	kindJSON, _ := json.Marshal(kindCounts)
	roleJSON, _ := json.Marshal(roleCounts)
	if _, err := tx.Exec(ctx, `
		INSERT INTO relay_intel_snapshot (id, computed_at, kind_counts, role_declarers, last_duration_ms, last_error, popular_relays_computed_at)
		VALUES (true, now(), $1::jsonb, $2::jsonb, $3, NULL, now())
		ON CONFLICT (id) DO UPDATE
		SET computed_at = EXCLUDED.computed_at,
		    kind_counts = EXCLUDED.kind_counts,
		    role_declarers = EXCLUDED.role_declarers,
		    last_duration_ms = EXCLUDED.last_duration_ms,
		    last_error = NULL,
		    popular_relays_computed_at = EXCLUDED.popular_relays_computed_at
	`, kindJSON, roleJSON, time.Since(started).Milliseconds()); err != nil {
		return fmt.Errorf("upsert relay intel snapshot: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	for role, count := range roleCounts {
		metrics.SetRelayIntelDeclarers(role, float64(count))
	}
	metrics.SetRelayIntelStatsAge(0)
	return nil
}

const refreshMembershipFilter = `public_safe AND endpoint_url <> ''
	AND ($1 = '' OR pubkey <> $1)
	AND pubkey NOT IN (SELECT pubkey FROM relay_probe_identities)`

// Live heads are the view's join input: not client-side, and not covered by
// a deletion. Kind-3 and kind-10051 suppression still looks at every kind-10002
// head, including a deleted or client-side one, which is what the view does.
const stageLiveHeadsSQL = `
CREATE TEMP TABLE relay_stats_live_heads ON COMMIT DROP AS
SELECT h.pubkey, h.source_kind, h.d_tag, h.event_id
FROM relay_config_heads h
WHERE NOT h.client_side_only
  AND NOT EXISTS (
      SELECT 1 FROM deletion_addresses d
      WHERE d.pubkey = h.pubkey
        AND d.kind = h.source_kind
        AND d.d_tag = h.d_tag
        AND d.created_at >= h.created_at
  )
  AND NOT EXISTS (
      SELECT 1 FROM deletion_events de
      WHERE de.target_event_id = h.event_id
        AND de.deleter_pubkey = h.pubkey
  )`

const stageModernPubkeysSQL = `
CREATE TEMP TABLE relay_stats_modern_pubkeys ON COMMIT DROP AS
SELECT DISTINCT pubkey
FROM relay_config_heads
WHERE source_kind = 10002 AND d_tag = ''`

const refreshMembershipsSQL = `
CREATE TEMP TABLE relay_stats_input ON COMMIT DROP AS
SELECT m.url_key, m.role, m.endpoint_url, m.endpoint_type, m.pubkey, m.declaration_source
FROM relay_role_memberships m
JOIN pg_temp.relay_stats_live_heads h
  ON h.pubkey = m.pubkey
 AND h.source_kind = m.source_kind
 AND h.d_tag = m.d_tag
 AND h.event_id = m.source_event_id
WHERE m.public_safe
  AND m.endpoint_url <> ''
  AND ($1 = '' OR m.pubkey <> $1)
  AND m.pubkey NOT IN (SELECT pubkey FROM relay_probe_identities)
  AND NOT (
      m.source_kind = 3
      AND m.role IN ('public_inbox', 'public_outbox')
      AND EXISTS (
          SELECT 1 FROM pg_temp.relay_stats_modern_pubkeys modern
          WHERE modern.pubkey = m.pubkey
      )
  )
  AND NOT (
      m.source_kind = 10051
      AND EXISTS (
          SELECT 1 FROM pg_temp.relay_stats_modern_pubkeys modern
          WHERE modern.pubkey = m.pubkey
      )
  )
UNION ALL
SELECT m.url_key, 'keypackage', m.endpoint_url, m.endpoint_type, m.pubkey, 'modern'
FROM relay_role_memberships m
JOIN pg_temp.relay_stats_live_heads h
  ON h.pubkey = m.pubkey
 AND h.source_kind = 10002
 AND h.d_tag = ''
 AND h.event_id = m.source_event_id
WHERE m.role = 'public_outbox'
  AND m.source_kind = 10002
  AND m.public_safe
  AND m.endpoint_url <> ''
  AND ($1 = '' OR m.pubkey <> $1)
  AND m.pubkey NOT IN (SELECT pubkey FROM relay_probe_identities)`

func stageRelayStatsInput(ctx context.Context, tx pgx.Tx, excludePubkey string) error {
	if _, err := tx.Exec(ctx, stageLiveHeadsSQL); err != nil {
		return fmt.Errorf("stage live relay heads: %w", err)
	}
	if _, err := tx.Exec(ctx, `ANALYZE pg_temp.relay_stats_live_heads`); err != nil {
		return fmt.Errorf("analyze live relay heads: %w", err)
	}
	if _, err := tx.Exec(ctx, stageModernPubkeysSQL); err != nil {
		return fmt.Errorf("stage modern relay pubkeys: %w", err)
	}
	// A hash join of one sequential membership scan finishes; an index walk of
	// the same rows does not. Restore index scans before the smaller rollups.
	if _, err := tx.Exec(ctx, `
		SET LOCAL enable_indexscan = off;
		SET LOCAL enable_bitmapscan = off;
		SET LOCAL enable_mergejoin = off;
	`); err != nil {
		return fmt.Errorf("set relay membership scan options: %w", err)
	}
	if _, err := tx.Exec(ctx, refreshMembershipsSQL, excludePubkey); err != nil {
		return fmt.Errorf("stage effective relay memberships: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		SET LOCAL enable_indexscan = on;
		SET LOCAL enable_bitmapscan = on;
		SET LOCAL enable_mergejoin = on;
	`); err != nil {
		return fmt.Errorf("restore relay membership scan options: %w", err)
	}
	return nil
}

// Keep endpoint display fields out of the largest per-author grouping.
// The minimum over all declared endpoint metadata is the same as the
// minimum over the per-author minima for that endpoint and role.
const refreshRankingsSQL = `
WITH metadata AS (
	SELECT url_key, role, min(endpoint_url) AS endpoint_url, min(endpoint_type) AS endpoint_type
	FROM pg_temp.relay_stats_input
	GROUP BY url_key, role
), ranking AS (
	SELECT base.url_key, base.role,
	       count(*) AS distinct_users,
	       COALESCE(sum(LEAST(GREATEST(ts.score, 0), 1)), 0) AS trust_weighted,
	       count(*) FILTER (WHERE active.pubkey IS NOT NULL) AS active_users,
	       count(*) FILTER (WHERE base.modern) AS modern_users,
	       count(*) FILTER (WHERE base.legacy) AS legacy_users
	FROM (
		SELECT url_key, role, pubkey,
		       bool_or(declaration_source = 'modern') AS modern,
		       bool_or(declaration_source = 'legacy') AS legacy
		FROM pg_temp.relay_stats_input
		GROUP BY url_key, role, pubkey
	) base
	LEFT JOIN trust_scores_global ts ON ts.pubkey = base.pubkey
	LEFT JOIN (
		SELECT DISTINCT pubkey FROM author_activity_daily
		WHERE activity_date >= CURRENT_DATE - 30 AND post_count > 0
	) active ON active.pubkey = base.pubkey
	GROUP BY base.url_key, base.role
)
INSERT INTO relay_role_stats (
	url_key, role, endpoint_url, endpoint_type,
	distinct_users, trust_weighted, active_users,
	modern_users, legacy_users, net_user_delta_7d, computed_at
)
SELECT ranking.url_key, ranking.role, metadata.endpoint_url, metadata.endpoint_type,
       ranking.distinct_users, ranking.trust_weighted, ranking.active_users,
       ranking.modern_users, ranking.legacy_users, 0, now()
FROM ranking JOIN metadata USING (url_key, role)
`

const refreshAdoptionSQL = `
INSERT INTO relay_endpoint_adoption (url_key, endpoint_url, endpoint_type, distinct_users, computed_at, public_distinct_users)
SELECT url_key, min(endpoint_url), min(endpoint_type), count(DISTINCT pubkey), now(),
       count(DISTINCT pubkey) FILTER (WHERE role IN ($2, $3))
FROM pg_temp.relay_stats_input
WHERE role <> $1
GROUP BY url_key
`

const refreshDeclarersSQL = `
SELECT role, count(DISTINCT pubkey)
FROM pg_temp.relay_stats_input
GROUP BY role
`

// StatsAge returns how long ago the snapshot was computed.
func StatsAge(ctx context.Context, pool *pgxpool.Pool, now time.Time) (time.Duration, bool, error) {
	var computed time.Time
	err := pool.QueryRow(ctx, `SELECT computed_at FROM relay_intel_snapshot WHERE id`).Scan(&computed)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, wrapDB(err)
	}
	if now.IsZero() {
		now = time.Now()
	}
	return now.Sub(computed), true, nil
}

// RecordStatsFailure stores the latest statistics error without moving the
// last successful computed_at timestamp.
func RecordStatsFailure(ctx context.Context, pool *pgxpool.Pool, cause error) error {
	if pool == nil || cause == nil {
		return nil
	}
	text := cause.Error()
	if len(text) > 500 {
		text = text[:500]
	}
	_, err := pool.Exec(ctx, `
		INSERT INTO relay_intel_snapshot (id, computed_at, last_error, last_failure_at)
		VALUES (true, now(), $1, now())
		ON CONFLICT (id) DO UPDATE
		SET last_error = EXCLUDED.last_error,
		    last_failure_at = EXCLUDED.last_failure_at
	`, text)
	return wrapDB(err)
}
