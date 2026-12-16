package relayregistry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/relaylookup"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

// Store provides persistence for the relay registry, probe observations,
// and desired set snapshots. It owns no orchestration logic.
type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// UpsertSeedRelay inserts or updates a configured bootstrap seed.
// Seeds are competitive floor entries (source_seed=true, active, no pin),
// not permanent pins — admission scoring and caps may demote them. Operator
// blocked/drained policies and source_manual pins are preserved. Legacy
// seed-derived pins (pinned without source_manual) are cleared to active/none
// so free competition can take over on the next refresh.
func (s *Store) UpsertSeedRelay(ctx context.Context, urlKey, normalizedURL string) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO relay_registry (
			url_key, normalized_url, source_seed, manual_policy, admission_state
		) VALUES ($1, $2, TRUE, 'none', 'active')
		ON CONFLICT (url_key) DO UPDATE
		SET source_seed = TRUE,
		    normalized_url = EXCLUDED.normalized_url,
		    last_seen_at = now(),
		    updated_at = now(),
		    manual_policy = CASE
		        WHEN relay_registry.manual_policy IN ('blocked', 'drained')
		            THEN relay_registry.manual_policy
		        WHEN relay_registry.source_manual
		             AND relay_registry.manual_policy = 'pinned'
		            THEN relay_registry.manual_policy
		        ELSE 'none'
		    END,
		    admission_state = CASE
		        WHEN relay_registry.manual_policy IN ('blocked', 'drained')
		            THEN relay_registry.admission_state
		        WHEN relay_registry.source_manual
		             AND relay_registry.manual_policy = 'pinned'
		            THEN relay_registry.admission_state
		        WHEN relay_registry.admission_state = 'pinned'
		            THEN 'active'
		        ELSE relay_registry.admission_state
		    END
	`, urlKey, normalizedURL)
	if err != nil {
		return fmt.Errorf("upsert seed relay: %w", err)
	}
	return nil
}

// ClearMissingSeedRelays makes the keep set authoritative for source_seed:
// any row still marked source_seed whose url_key is not in keepURLKeys loses
// the seed flag. Legacy seed-derived pins are cleared (manual_policy pinned →
// none, admission_state pinned → inactive). Operator blocked/drained policies
// and source_manual pins are preserved. An empty keep set clears every
// source_seed row.
//
// Returns the number of rows updated.
func (s *Store) ClearMissingSeedRelays(ctx context.Context, keepURLKeys []string) (int64, error) {
	if keepURLKeys == nil {
		keepURLKeys = []string{}
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE relay_registry
		SET source_seed = FALSE,
		    manual_policy = CASE
		        WHEN source_manual AND manual_policy = 'pinned' THEN manual_policy
		        WHEN manual_policy = 'pinned' THEN 'none'
		        ELSE manual_policy
		    END,
		    admission_state = CASE
		        WHEN source_manual AND manual_policy = 'pinned' THEN admission_state
		        WHEN admission_state = 'pinned' THEN 'inactive'
		        ELSE admission_state
		    END,
		    updated_at = now()
		WHERE source_seed = TRUE
		  AND url_key <> ALL($1::text[])
	`, keepURLKeys)
	if err != nil {
		return 0, fmt.Errorf("clear missing seed relays: %w", err)
	}
	return tag.RowsAffected(), nil
}

// EnsureRelayExists inserts a candidate registry row when missing. It does not
// mark the relay as a seed or apply a pin; use SetManualPolicy for operator
// overrides and UpsertSeedRelay for configured bootstrap seeds.
func (s *Store) EnsureRelayExists(ctx context.Context, urlKey, normalizedURL string) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO relay_registry (
			url_key, normalized_url, source_seed, manual_policy, admission_state
		) VALUES ($1, $2, FALSE, 'none', 'candidate')
		ON CONFLICT (url_key) DO UPDATE
		SET normalized_url = EXCLUDED.normalized_url,
		    last_seen_at = now(),
		    updated_at = now()
	`, urlKey, normalizedURL)
	if err != nil {
		return fmt.Errorf("ensure relay exists: %w", err)
	}
	return nil
}

// ListURLKeys returns the set of url_key values currently in the registry.
func (s *Store) ListURLKeys(ctx context.Context) (map[string]struct{}, error) {
	rows, err := s.pool.Query(ctx, `SELECT url_key FROM relay_registry`)
	if err != nil {
		return nil, fmt.Errorf("list relay registry url keys: %w", err)
	}
	defer rows.Close()

	out := make(map[string]struct{})
	for rows.Next() {
		var urlKey string
		if err := rows.Scan(&urlKey); err != nil {
			return nil, fmt.Errorf("scan relay registry url key: %w", err)
		}
		out[urlKey] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read relay registry url keys: %w", err)
	}
	return out, nil
}

// CountRelaysByHost returns how many registry rows exist per hostname
// (lowercased, port included when present). Discovery uses this to cap junk
// path-variant URLs of one host from flooding the candidate pool.
func (s *Store) CountRelaysByHost(ctx context.Context) (map[string]int, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT split_part(split_part(normalized_url, '://', 2), '/', 1) AS host,
		       COUNT(*)::int
		FROM relay_registry
		GROUP BY 1
	`)
	if err != nil {
		return nil, fmt.Errorf("count relay registry hosts: %w", err)
	}
	defer rows.Close()

	out := make(map[string]int)
	for rows.Next() {
		var host string
		var count int
		if err := rows.Scan(&host, &count); err != nil {
			return nil, fmt.Errorf("scan relay registry host count: %w", err)
		}
		if host == "" {
			continue
		}
		out[host] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read relay registry host counts: %w", err)
	}
	return out, nil
}

// UpsertDiscoveredRelay inserts or updates a candidate relay discovered from user relay lists.
func (s *Store) UpsertDiscoveredRelay(
	ctx context.Context,
	urlKey, normalizedURL string,
	distinctUserRefCount int,
	weightedScore float64,
) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO relay_registry (
			url_key, normalized_url, source_user_list,
			distinct_user_ref_count, weighted_user_ref_score
		) VALUES ($1, $2, TRUE, $3, $4)
		ON CONFLICT (url_key) DO UPDATE
		SET source_user_list = TRUE,
		    distinct_user_ref_count = EXCLUDED.distinct_user_ref_count,
		    weighted_user_ref_score = EXCLUDED.weighted_user_ref_score,
		    last_seen_at = now(),
		    updated_at = now()
	`, urlKey, normalizedURL, distinctUserRefCount, weightedScore)
	if err != nil {
		return fmt.Errorf("upsert discovered relay: %w", err)
	}
	return nil
}

// SetManualPolicy applies an operator override to a relay and marks
// source_manual so seed reconciliation cannot overwrite a real ops pin.
// Clearing the policy (none) also clears source_manual.
func (s *Store) SetManualPolicy(ctx context.Context, urlKey string, policy ManualPolicy) error {
	if !policy.Valid() {
		return fmt.Errorf("invalid manual policy: %q", policy)
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE relay_registry
		SET manual_policy = $2,
		    source_manual = ($2 <> 'none'),
		    updated_at = now()
		WHERE url_key = $1
	`, urlKey, string(policy))
	if err != nil {
		return fmt.Errorf("set manual policy: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("relay %q not found in registry", urlKey)
	}
	return nil
}

// SetAdmissionState updates the admission state and score for a relay.
// Crossing into or out of the indexed set appends a coverage-change row.
func (s *Store) SetAdmissionState(
	ctx context.Context,
	urlKey string,
	state AdmissionState,
	score float64,
	scoreComponents json.RawMessage,
) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin admission update: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var previous AdmissionState
	var normalizedURL string
	err = tx.QueryRow(ctx, `
		SELECT admission_state, normalized_url
		FROM relay_registry
		WHERE url_key = $1
		FOR UPDATE
	`, urlKey).Scan(&previous, &normalizedURL)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return fmt.Errorf("read admission state: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE relay_registry
		SET admission_state = $2,
		    score = $3,
		    score_components_json = $4,
		    updated_at = now()
		WHERE url_key = $1
	`, urlKey, string(state), score, scoreComponents); err != nil {
		return fmt.Errorf("set admission state: %w", err)
	}
	if kind, ok := CoverageChangeKind(previous, state); ok {
		host := CoverageHost(normalizedURL)
		if host == "" {
			host = urlKey
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO relay_coverage_changes (url_key, host, from_state, to_state, change_kind)
			VALUES ($1, $2, $3, $4, $5)
		`, urlKey, host, string(previous), string(state), kind); err != nil {
			return fmt.Errorf("record coverage change: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit admission update: %w", err)
	}
	return nil
}

// UpdateProbeRollup updates the relay's current probe summary fields from an observation.
// A failed attempt does not clear last_eose_success_at. Catalog membership uses
// that timestamp so one later failure does not drop a relay that succeeded
// inside the freshness window.
func (s *Store) UpdateProbeRollup(ctx context.Context, urlKey string, status ProbeStatus,
	connectOK, subscribeOK, eoseOK bool,
	avgConnectLatency, avgEOSELatency *float64,
	probeFailRate, yieldScore, duplicateRatio float64,
) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE relay_registry
		SET last_probe_at = now(),
		    last_probe_status = $2,
		    last_connect_ok = $3,
		    last_subscribe_ok = $4,
		    last_eose_ok = $5,
		    last_eose_success_at = CASE
		        WHEN $5 THEN now()
		        ELSE last_eose_success_at
		    END,
		    avg_connect_latency_ms = $6,
		    avg_eose_latency_ms = $7,
		    probe_fail_rate = $8,
		    yield_score = $9,
		    duplicate_ratio = $10,
		    updated_at = now()
		WHERE url_key = $1
	`, urlKey, string(status), connectOK, subscribeOK, eoseOK,
		avgConnectLatency, avgEOSELatency, probeFailRate, yieldScore, duplicateRatio)
	if err != nil {
		return fmt.Errorf("update probe rollup: %w", err)
	}
	return nil
}

// GetRelay returns a single relay registry record by url_key.
func (s *Store) GetRelay(ctx context.Context, urlKey string) (RelayRecord, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT url_key, normalized_url, discovered_at, last_seen_at,
		       source_seed, source_user_list, source_manual,
		       manual_policy, admission_state,
		       score, distinct_user_ref_count, weighted_user_ref_score,
		       last_probe_at, last_probe_status,
		       last_connect_ok, last_subscribe_ok, last_eose_ok,
		       avg_connect_latency_ms, avg_eose_latency_ms,
		       probe_fail_rate, yield_score, duplicate_ratio,
		       score_components_json, capability_summary_json, notes_json,
		       updated_at
		FROM relay_registry
		WHERE url_key = $1
	`, urlKey)
	return scanRelayRecord(row)
}

// ListRelays returns relay registry rows matching the given filter.
func (s *Store) ListRelays(ctx context.Context, filter ListFilter) ([]RelayRecord, error) {
	var conditions []string
	var args []any
	argIdx := 1

	if len(filter.AdmissionStates) > 0 {
		strs := make([]string, len(filter.AdmissionStates))
		for i, st := range filter.AdmissionStates {
			strs[i] = string(st)
		}
		conditions = append(conditions, fmt.Sprintf("admission_state = ANY($%d)", argIdx))
		args = append(args, strs)
		argIdx++
	}
	if len(filter.ManualPolicies) > 0 {
		strs := make([]string, len(filter.ManualPolicies))
		for i, p := range filter.ManualPolicies {
			strs[i] = string(p)
		}
		conditions = append(conditions, fmt.Sprintf("manual_policy = ANY($%d)", argIdx))
		args = append(args, strs)
	}

	query := `
		SELECT url_key, normalized_url, discovered_at, last_seen_at,
		       source_seed, source_user_list, source_manual,
		       manual_policy, admission_state,
		       score, distinct_user_ref_count, weighted_user_ref_score,
		       last_probe_at, last_probe_status,
		       last_connect_ok, last_subscribe_ok, last_eose_ok,
		       avg_connect_latency_ms, avg_eose_latency_ms,
		       probe_fail_rate, yield_score, duplicate_ratio,
		       score_components_json, capability_summary_json, notes_json,
		       updated_at
		FROM relay_registry`

	if len(conditions) > 0 {
		query += " WHERE " + strings.Join(conditions, " AND ")
	}
	query += " ORDER BY score DESC, normalized_url ASC"

	limit := filter.Limit
	if limit <= 0 {
		limit = 500
	}
	query += fmt.Sprintf(" LIMIT %d", limit)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list relays: %w", err)
	}
	defer rows.Close()

	var out []RelayRecord
	for rows.Next() {
		rec, err := scanRelayRecordFromRows(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read relay rows: %w", err)
	}
	return out, nil
}

// GetDesiredActiveRelays returns the relay URLs from the most recently published desired set.
func (s *Store) GetDesiredActiveRelays(ctx context.Context) ([]string, error) {
	var urlsJSON json.RawMessage
	err := s.pool.QueryRow(ctx, `
		SELECT relay_urls_json
		FROM relay_desired_set
		ORDER BY published_at DESC
		LIMIT 1
	`).Scan(&urlsJSON)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get desired active relays: %w", err)
	}
	var urls []string
	if err := json.Unmarshal(urlsJSON, &urls); err != nil {
		return nil, fmt.Errorf("decode desired relay urls: %w", err)
	}
	return urls, nil
}

// ListGuardedLiveRelays uses current eligibility and fresh probe evidence.
// A relay that repeatedly failed in the real subscription with no checkpoint
// progress is tried after other eligible relays with the same manual priority.
// The checkpoint evidence survives ingestor restarts.
func (s *Store) ListGuardedLiveRelays(ctx context.Context, filterGroup string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT r.normalized_url
		FROM relay_registry r
		LEFT JOIN ingest_checkpoints c
		  ON c.relay_url = r.normalized_url AND c.mode = 'live' AND c.filter_group = $1
		WHERE r.admission_state IN ('active', 'pinned')
		  AND r.manual_policy NOT IN ('blocked', 'drained')
		  AND r.last_probe_status = 'ok' AND r.last_eose_ok IS TRUE
		  AND r.last_probe_at >= now() - interval '30 minutes'
		ORDER BY (r.manual_policy = 'pinned') DESC,
		         CASE WHEN c.status = 'disconnected' AND c.last_error_at IS NOT NULL
		                   AND c.reconnect_count >= 3 AND c.last_progress_at IS NULL
		              THEN 1 ELSE 0 END,
		         r.score DESC, r.normalized_url ASC
		LIMIT 64
	`, filterGroup)
	if err != nil {
		return nil, fmt.Errorf("list guarded live relays: %w", err)
	}
	defer rows.Close()
	var urls []string
	for rows.Next() {
		var url string
		if err := rows.Scan(&url); err != nil {
			return nil, err
		}
		urls = append(urls, url)
	}
	return urls, rows.Err()
}

// PublishDesiredSet atomically records a new desired active relay set snapshot.
func (s *Store) PublishDesiredSet(ctx context.Context, relayURLs []string, source, notes string) error {
	urlsJSON, err := json.Marshal(relayURLs)
	if err != nil {
		return fmt.Errorf("marshal desired set: %w", err)
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO relay_desired_set (relay_urls_json, source, notes)
		VALUES ($1, $2, $3)
	`, urlsJSON, source, notes)
	if err != nil {
		return fmt.Errorf("publish desired set: %w", err)
	}
	return nil
}

// InsertProbeObservation persists a single probe result.
func (s *Store) InsertProbeObservation(ctx context.Context, obs ProbeObservation) error {
	return insertProbeObservation(ctx, s.pool, obs)
}

func insertProbeObservation(ctx context.Context, db interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, obs ProbeObservation) error {
	_, err := db.Exec(ctx, `
		INSERT INTO relay_probe_observations (
			url_key, probed_at, connect_ok, subscribe_ok, eose_ok,
			connect_latency_ms, eose_latency_ms,
			error_code, error_text_short,
			sample_yield_count, sample_duplicate_ratio,
			capability_snapshot_json
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
	`, obs.URLKey, obs.ProbedAt, obs.ConnectOK, obs.SubscribeOK, obs.EOSEOK,
		obs.ConnectLatencyMs, obs.EOSELatencyMs,
		obs.ErrorCode, obs.ErrorTextShort,
		obs.SampleYieldCount, obs.SampleDupRatio, obs.CapabilityJSON)
	if err != nil {
		return fmt.Errorf("insert probe observation: %w", err)
	}
	return nil
}

// ListRecentObservations returns the most recent probe observations for a relay.
func (s *Store) ListRecentObservations(ctx context.Context, urlKey string, limit int) ([]ProbeObservation, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, url_key, probed_at, connect_ok, subscribe_ok, eose_ok,
		       connect_latency_ms, eose_latency_ms,
		       error_code, error_text_short,
		       sample_yield_count, sample_duplicate_ratio,
		       capability_snapshot_json
		FROM relay_probe_observations
		WHERE url_key = $1
		ORDER BY probed_at DESC
		LIMIT $2
	`, urlKey, limit)
	if err != nil {
		return nil, fmt.Errorf("list observations: %w", err)
	}
	defer rows.Close()

	var out []ProbeObservation
	for rows.Next() {
		var o ProbeObservation
		if err := rows.Scan(
			&o.ID, &o.URLKey, &o.ProbedAt,
			&o.ConnectOK, &o.SubscribeOK, &o.EOSEOK,
			&o.ConnectLatencyMs, &o.EOSELatencyMs,
			&o.ErrorCode, &o.ErrorTextShort,
			&o.SampleYieldCount, &o.SampleDupRatio, &o.CapabilityJSON,
		); err != nil {
			return nil, fmt.Errorf("scan observation: %w", err)
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// PurgeOldObservations deletes probe observations older than the given cutoff.
func (s *Store) PurgeOldObservations(ctx context.Context, olderThan time.Time, limit int) (int64, error) {
	if limit <= 0 {
		limit = 1000
	}
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM relay_probe_observations
		WHERE id IN (
			SELECT id FROM relay_probe_observations
			WHERE probed_at < $1
			ORDER BY probed_at ASC
			LIMIT $2
		)
	`, olderThan, limit)
	if err != nil {
		return 0, fmt.Errorf("purge old observations: %w", err)
	}
	return tag.RowsAffected(), nil
}

// GetActiveAndPinnedRelayURLs returns the normalized URLs of all relays currently
// in active or pinned admission state. Used for desired set derivation.
func (s *Store) GetActiveAndPinnedRelayURLs(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT normalized_url
		FROM relay_registry
		WHERE admission_state IN ('active', 'pinned')
		  AND manual_policy != 'blocked'
		  AND manual_policy != 'drained'
		ORDER BY score DESC, normalized_url ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("get active/pinned relay urls: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var url string
		if err := rows.Scan(&url); err != nil {
			return nil, fmt.Errorf("scan relay url: %w", err)
		}
		out = append(out, url)
	}
	return out, rows.Err()
}

// ProbeOKRelaySet returns the subset of urls whose latest probe connected,
// subscribed, and reached EOSE. Blocked and drained relays are excluded.
// Admission state is ignored: a relay that is healthy but not in the live
// firehose is still a valid on-demand target. urls must already be normalized.
// The result set preserves nothing about order; callers walk their own list.
func (s *Store) ProbeOKRelaySet(ctx context.Context, urls []string) (map[string]struct{}, error) {
	out := make(map[string]struct{})
	if s == nil || s.pool == nil || len(urls) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT normalized_url
		FROM relay_registry
		WHERE normalized_url = ANY($1)
		  AND manual_policy NOT IN ('blocked', 'drained')
		  AND last_probe_status = 'ok'
		  AND last_eose_ok IS TRUE
	`, urls)
	if err != nil {
		return nil, fmt.Errorf("probe-ok relays: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var relayURL string
		if err := rows.Scan(&relayURL); err != nil {
			return nil, fmt.Errorf("scan probe-ok relay: %w", err)
		}
		out[relayURL] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read probe-ok relays: %w", err)
	}
	return out, nil
}

// ListFastHealthyLookupRelays returns active/pinned relays whose most recent
// probe fully succeeded (connect+subscribe+EOSE), ranked by connect+EOSE
// latency then score. Popularity score is a tie-break only — slow firehoses
// must not win event-fallback fanout. avg_connect_latency_ms/avg_eose_latency_ms
// are overwritten from the latest probe only (relayprobe.Scheduler.persistResult),
// not a true rolling average, and are set to NULL together with last_eose_ok=false
// whenever the latest probe's EOSE step failed. Requiring last_eose_ok IS TRUE
// guarantees both latency columns are non-null real measurements here, so a
// relay that merely connected but failed EOSE can't win ranking via a false
// COALESCE-to-zero latency. Extra rows are fetched so callers can drop
// directory relays and still fill the fanout cap.
func (s *Store) ListFastHealthyLookupRelays(ctx context.Context, limit int) ([]string, error) {
	if limit <= 0 {
		limit = 3
	}
	fetch := limit + 8
	if fetch < limit*3 {
		fetch = limit * 3
	}
	rows, err := s.pool.Query(ctx, `
		SELECT normalized_url
		FROM relay_registry
		WHERE admission_state IN ('active', 'pinned')
		  AND manual_policy != 'blocked'
		  AND manual_policy != 'drained'
		  AND last_eose_ok IS TRUE
		ORDER BY
		  (COALESCE(avg_connect_latency_ms, 10000) + COALESCE(avg_eose_latency_ms, 10000)) ASC,
		  score DESC,
		  normalized_url ASC
		LIMIT $1
	`, fetch)
	if err != nil {
		return nil, fmt.Errorf("list fast healthy lookup relays: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var url string
		if err := rows.Scan(&url); err != nil {
			return nil, fmt.Errorf("scan lookup relay url: %w", err)
		}
		out = append(out, url)
	}
	return out, rows.Err()
}

// ListRelaysForProbing returns relays that should be probed this cycle.
//
// The probe budget is split between two pools:
//
//   - live (probation/active/pinned): keeps admission-relevant health data
//     fresh, stalest relay first.
//   - discovery (candidate/inactive): evaluates relays that have never (or
//     least recently) been probed so candidates can actually advance.
//
// The previous single-tier query ordered by popularity before staleness,
// which pinned every cycle's entire budget to the same top-N most-referenced
// probation relays: production accumulated ~3.4k candidates of which only 4
// had ever been probed, freezing dynamic relay discovery entirely. Ordering
// by staleness first rotates each pool; popularity only breaks ties.
func (s *Store) ListRelaysForProbing(ctx context.Context, limit int) ([]RelayRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	liveBudget := (limit + 1) / 2
	discoveryBudget := limit - liveBudget
	rows, err := s.pool.Query(ctx, `
		WITH live AS (
			SELECT url_key, normalized_url, discovered_at, last_seen_at,
			       source_seed, source_user_list, source_manual,
			       manual_policy, admission_state,
			       score, distinct_user_ref_count, weighted_user_ref_score,
			       last_probe_at, last_probe_status,
			       last_connect_ok, last_subscribe_ok, last_eose_ok,
			       avg_connect_latency_ms, avg_eose_latency_ms,
			       probe_fail_rate, yield_score, duplicate_ratio,
			       score_components_json, capability_summary_json, notes_json,
			       updated_at
			FROM relay_registry
			WHERE manual_policy != 'blocked'
			  AND admission_state IN ('probation', 'active', 'pinned')
			ORDER BY
				COALESCE(last_probe_at, '1970-01-01'::timestamptz) ASC,
				distinct_user_ref_count DESC
			LIMIT $1
		), discovery AS (
			SELECT url_key, normalized_url, discovered_at, last_seen_at,
			       source_seed, source_user_list, source_manual,
			       manual_policy, admission_state,
			       score, distinct_user_ref_count, weighted_user_ref_score,
			       last_probe_at, last_probe_status,
			       last_connect_ok, last_subscribe_ok, last_eose_ok,
			       avg_connect_latency_ms, avg_eose_latency_ms,
			       probe_fail_rate, yield_score, duplicate_ratio,
			       score_components_json, capability_summary_json, notes_json,
			       updated_at
			FROM relay_registry
			WHERE manual_policy != 'blocked'
			  AND admission_state IN ('candidate', 'inactive')
			ORDER BY
				COALESCE(last_probe_at, '1970-01-01'::timestamptz) ASC,
				distinct_user_ref_count DESC
			LIMIT $2
		)
		SELECT * FROM live
		UNION ALL
		SELECT * FROM discovery
	`, liveBudget, discoveryBudget)
	if err != nil {
		return nil, fmt.Errorf("list relays for probing: %w", err)
	}
	defer rows.Close()

	var out []RelayRecord
	for rows.Next() {
		rec, err := scanRelayRecordFromRows(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// relayRecordSelectList is the column order scanRelayRecordFromRows expects.
const relayRecordSelectList = `
	url_key, normalized_url, discovered_at, last_seen_at,
	source_seed, source_user_list, source_manual,
	manual_policy, admission_state,
	score, distinct_user_ref_count, weighted_user_ref_score,
	last_probe_at, last_probe_status,
	last_connect_ok, last_subscribe_ok, last_eose_ok,
	avg_connect_latency_ms, avg_eose_latency_ms,
	probe_fail_rate, yield_score, duplicate_ratio,
	score_components_json, capability_summary_json, notes_json,
	updated_at`

// ListPopularRelays returns public relays ordered by how many users list them.
// Discovery refreshes distinct_user_ref_count; this read is that ranking, not
// a scan of relay_lists_latest. Blocked, directory, and non-public URLs are
// omitted. Relays below minUsers are omitted. Probe freshness is not
// required: a relay people list still ranks when NostrMash has not probed it.
// total is the full eligible count, and records is the first limit of that
// order (users descending, URL ascending).
func (s *Store) ListPopularRelays(ctx context.Context, minUsers, limit int) ([]RelayRecord, int, error) {
	if limit <= 0 {
		limit = 50
	}
	if minUsers < 0 {
		minUsers = 0
	}
	rows, err := s.pool.Query(ctx, `
		SELECT normalized_url
		FROM relay_registry
		WHERE distinct_user_ref_count >= $1
		  AND manual_policy <> 'blocked'
		  AND normalized_url LIKE 'wss://%'
		ORDER BY distinct_user_ref_count DESC, normalized_url ASC
	`, minUsers)
	if err != nil {
		return nil, 0, fmt.Errorf("list popular relay urls: %w", err)
	}
	defer rows.Close()
	eligible := make([]string, 0, limit)
	for rows.Next() {
		var normalizedURL string
		if err := rows.Scan(&normalizedURL); err != nil {
			return nil, 0, fmt.Errorf("scan popular relay url: %w", err)
		}
		if !CatalogRelayEligible(normalizedURL) {
			continue
		}
		eligible = append(eligible, normalizedURL)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read popular relay urls: %w", err)
	}
	total := len(eligible)
	if len(eligible) > limit {
		eligible = eligible[:limit]
	}
	if len(eligible) == 0 {
		return nil, total, nil
	}
	records, err := s.queryRelayRecords(ctx, `
		SELECT `+relayRecordSelectList+`
		FROM relay_registry
		WHERE normalized_url = ANY($1::text[])
	`, eligible)
	if err != nil {
		return nil, 0, fmt.Errorf("load popular relays: %w", err)
	}
	byURL := make(map[string]RelayRecord, len(records))
	for _, rec := range records {
		byURL[rec.NormalizedURL] = rec
	}
	out := make([]RelayRecord, 0, len(eligible))
	for _, normalizedURL := range eligible {
		rec, ok := byURL[normalizedURL]
		if !ok {
			continue
		}
		out = append(out, rec)
	}
	return out, total, nil
}

// ListRelayCatalog returns public wss relays with a successful read at or
// after freshSince. A later failed attempt does not remove the relay until
// that success ages out. Ranking is distinct users, then score, then URL.
// Admission state is ignored: a relay NostrMash is not ingesting can still be
// a broadcast target. Directory, blocked, drained, and non-public URLs are
// omitted. The query over-fetches so the Go filter can still fill limit.
func (s *Store) ListRelayCatalog(ctx context.Context, freshSince time.Time, limit int) ([]RelayRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	records, err := s.queryRelayRecords(ctx, `
		SELECT `+relayRecordSelectList+`
		FROM relay_registry
		WHERE normalized_url LIKE 'wss://%'
		  AND manual_policy NOT IN ('blocked', 'drained')
		  AND (
		    last_eose_success_at >= $1
		    OR (
		      last_probe_status = 'ok'
		      AND last_eose_ok IS TRUE
		      AND last_probe_at >= $1
		    )
		  )
		ORDER BY distinct_user_ref_count DESC, score DESC, normalized_url ASC
		LIMIT $2
	`, freshSince, limit+16)
	if err != nil {
		return nil, fmt.Errorf("list relay catalog: %w", err)
	}
	return takeCatalogEligible(records, limit), nil
}

// ListCatalogProbeTargets returns the stalest relays among the head most-listed
// public wss relays. Directory, blocked, and drained relays are excluded.
// Probe success is not required: the point of this slice is to keep the head
// inside the catalog freshness window. limit is how many of that head to dial
// this cycle, stalest first.
func (s *Store) ListCatalogProbeTargets(ctx context.Context, head, limit int) ([]RelayRecord, error) {
	if head <= 0 || limit <= 0 {
		return nil, nil
	}
	records, err := s.queryRelayRecords(ctx, `
		SELECT `+relayRecordSelectList+`
		FROM relay_registry
		WHERE normalized_url LIKE 'wss://%'
		  AND manual_policy NOT IN ('blocked', 'drained')
		ORDER BY distinct_user_ref_count DESC, score DESC, normalized_url ASC
		LIMIT $1
	`, head+16)
	if err != nil {
		return nil, fmt.Errorf("list catalog probe targets: %w", err)
	}
	headRecords := takeCatalogEligible(records, head)
	sort.SliceStable(headRecords, func(i, j int) bool {
		return catalogProbeStaler(headRecords[i], headRecords[j])
	})
	if len(headRecords) > limit {
		headRecords = headRecords[:limit]
	}
	return headRecords, nil
}

func (s *Store) queryRelayRecords(ctx context.Context, sql string, args ...any) ([]RelayRecord, error) {
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RelayRecord
	for rows.Next() {
		rec, err := scanRelayRecordFromRows(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ListRelaysForNIP11 returns public wss relays whose stored NIP-11 summary is
// missing or older than staleBefore. Blocked and drained relays are skipped.
// Directory relays are included. limit is applied after the public-URL filter.
func (s *Store) ListRelaysForNIP11(ctx context.Context, staleBefore time.Time, limit int) ([]RelayRecord, error) {
	if limit <= 0 {
		return nil, nil
	}
	records, err := s.queryRelayRecords(ctx, `
		SELECT `+relayRecordSelectList+`
		FROM relay_registry
		WHERE manual_policy NOT IN ('blocked', 'drained')
		  AND normalized_url LIKE 'wss://%'
		  AND (
		    capability_summary_json IS NULL
		    OR (capability_summary_json->>'fetched_at') IS NULL
		    OR (capability_summary_json->>'fetched_at')::timestamptz < $1
		  )
		ORDER BY (capability_summary_json->>'fetched_at')::timestamptz ASC NULLS FIRST,
		         normalized_url ASC
		LIMIT $2
	`, staleBefore, limit*4)
	if err != nil {
		return nil, fmt.Errorf("list relays for nip11: %w", err)
	}
	out := make([]RelayRecord, 0, limit)
	for _, rec := range records {
		if !NIP11FetchEligible(rec.NormalizedURL) {
			continue
		}
		out = append(out, rec)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

// UpdateCapabilitySummary stores one NIP-11 fetch result. It does not change
// probe fields. summary must be the JSON object produced for capability_summary_json.
func (s *Store) UpdateCapabilitySummary(ctx context.Context, urlKey string, summary json.RawMessage) error {
	if !json.Valid(summary) {
		return fmt.Errorf("capability summary is not valid json")
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE relay_registry
		SET capability_summary_json = $2::jsonb,
		    updated_at = now()
		WHERE url_key = $1
	`, urlKey, string(summary))
	if err != nil {
		return fmt.Errorf("update capability summary: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("update capability summary: relay not found")
	}
	return nil
}

// NIP11FetchEligible reports whether a stored relay should have its NIP-11
// document fetched. Cleartext and non-public URLs are excluded. Directory
// relays stay eligible so a relay page can still show their document.
func NIP11FetchEligible(normalizedURL string) bool {
	if !strings.HasPrefix(normalizedURL, "wss://") {
		return false
	}
	_, err := relayurl.NormalizePublic(normalizedURL)
	return err == nil
}

// CatalogRelayEligible reports whether a stored relay URL may appear in the
// public read catalog or its reserved probe head.
func CatalogRelayEligible(normalizedURL string) bool {
	if !strings.HasPrefix(normalizedURL, "wss://") {
		return false
	}
	if _, err := relayurl.NormalizePublic(normalizedURL); err != nil {
		return false
	}
	return !relaylookup.IsDirectoryRelay(normalizedURL)
}

func takeCatalogEligible(records []RelayRecord, limit int) []RelayRecord {
	if limit <= 0 {
		return nil
	}
	out := make([]RelayRecord, 0, limit)
	for _, rec := range records {
		if !CatalogRelayEligible(rec.NormalizedURL) {
			continue
		}
		out = append(out, rec)
		if len(out) == limit {
			break
		}
	}
	return out
}

// catalogProbeStaler orders nil probe times first, then older probes, then URL.
func catalogProbeStaler(a, b RelayRecord) bool {
	switch {
	case a.LastProbeAt == nil && b.LastProbeAt == nil:
		return a.NormalizedURL < b.NormalizedURL
	case a.LastProbeAt == nil:
		return true
	case b.LastProbeAt == nil:
		return false
	case !a.LastProbeAt.Equal(*b.LastProbeAt):
		return a.LastProbeAt.Before(*b.LastProbeAt)
	default:
		return a.NormalizedURL < b.NormalizedURL
	}
}

func scanRelayRecord(row pgx.Row) (RelayRecord, error) {
	var r RelayRecord
	var manualPolicy, admissionState string
	var probeStatus *string
	if err := row.Scan(
		&r.URLKey, &r.NormalizedURL, &r.DiscoveredAt, &r.LastSeenAt,
		&r.SourceSeed, &r.SourceUserList, &r.SourceManual,
		&manualPolicy, &admissionState,
		&r.Score, &r.DistinctUserRefCount, &r.WeightedUserRefScore,
		&r.LastProbeAt, &probeStatus,
		&r.LastConnectOK, &r.LastSubscribeOK, &r.LastEOSEOK,
		&r.AvgConnectLatency, &r.AvgEOSELatency,
		&r.ProbeFailRate, &r.YieldScore, &r.DuplicateRatio,
		&r.ScoreComponents, &r.CapabilitySummary, &r.Notes,
		&r.UpdatedAt,
	); err != nil {
		return r, fmt.Errorf("scan relay record: %w", err)
	}
	r.ManualPolicy = ManualPolicy(manualPolicy)
	r.AdmissionState = AdmissionState(admissionState)
	if probeStatus != nil {
		ps := ProbeStatus(*probeStatus)
		r.LastProbeStatus = &ps
	}
	return r, nil
}

func scanRelayRecordFromRows(rows pgx.Rows) (RelayRecord, error) {
	var r RelayRecord
	var manualPolicy, admissionState string
	var probeStatus *string
	if err := rows.Scan(
		&r.URLKey, &r.NormalizedURL, &r.DiscoveredAt, &r.LastSeenAt,
		&r.SourceSeed, &r.SourceUserList, &r.SourceManual,
		&manualPolicy, &admissionState,
		&r.Score, &r.DistinctUserRefCount, &r.WeightedUserRefScore,
		&r.LastProbeAt, &probeStatus,
		&r.LastConnectOK, &r.LastSubscribeOK, &r.LastEOSEOK,
		&r.AvgConnectLatency, &r.AvgEOSELatency,
		&r.ProbeFailRate, &r.YieldScore, &r.DuplicateRatio,
		&r.ScoreComponents, &r.CapabilitySummary, &r.Notes,
		&r.UpdatedAt,
	); err != nil {
		return r, fmt.Errorf("scan relay record: %w", err)
	}
	r.ManualPolicy = ManualPolicy(manualPolicy)
	r.AdmissionState = AdmissionState(admissionState)
	if probeStatus != nil {
		ps := ProbeStatus(*probeStatus)
		r.LastProbeStatus = &ps
	}
	return r, nil
}
